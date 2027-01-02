#Requires -Version 7.0
<#
.SYNOPSIS
  Start and verify the distributed Workflow Core development stack.
.NOTES
  The Hub owns PostgreSQL access. Processors and the Monitor connect through
  the Hub URL and bearer token and never receive WFC_PG.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'check-tools', 'bootstrap', 'setup', 'up', 'dev',
        'hub', 'processor', 'monitor', 'ui', 'install', 'db-up', 'db-schema',
        'db-down', 'db-logs', 'test', 'build', 'check', 'clean')]
    [string] $Task = 'help',
    [ValidateRange(1, 65535)][int] $PgPort = 55432,
    [Alias('ApiPort')][ValidateRange(1, 65535)][int] $MonitorPort = 5000,
    [ValidateRange(1, 65535)][int] $UiPort = 3000,
    [ValidateRange(1, 65535)][int] $HubPort = 5100,
    [string] $PgUser = 'workflow',
    [string] $PgPassword = 'workflow_dev_only',
    [string] $PgDatabase = 'workflow',
    [switch] $SkipDocker
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$RepoRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$MonitorDir = Join-Path $RepoRoot 'monitor'
$ComposeFile = Join-Path $RepoRoot 'deploy/compose.monitor.yaml'
$MonitorProject = Join-Path $RepoRoot 'monitor/api/WorkflowCore.Monitor.Api.csproj'
$HubProject = Join-Path $RepoRoot 'src/runtime/WorkflowCore.Hub.Server/WorkflowCore.Hub.Server.csproj'
$ProvisionerProject = Join-Path $RepoRoot 'samples/onboarding/dotnet/WorkflowCore.Provisioner.Host/WorkflowCore.Provisioner.Host.csproj'
$TestProject = Join-Path $RepoRoot 'tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj'
$CorepackCommand = if ($IsWindows) { 'corepack.cmd' } else { 'corepack' }
$LocalConnection = "Host=127.0.0.1;Port=$PgPort;Database=$PgDatabase;Username=$PgUser;Password=$PgPassword"

foreach ($setting in @(@('PG_PORT', "$PgPort"), @('PG_USER', $PgUser),
    @('PG_PASSWORD', $PgPassword), @('PG_DATABASE', $PgDatabase))) {
    [Environment]::SetEnvironmentVariable($setting[0], $setting[1], 'Process')
}

function Assert-Executable([string] $Name) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Missing required tool '$Name'. See monitor/README.md."
    }
}

function Invoke-External {
    param(
        [Parameter(Mandatory)][string] $Executable,
        [string[]] $Arguments = @(),
        [string] $Directory = $RepoRoot
    )
    Push-Location -LiteralPath $Directory
    try {
        & $Executable @Arguments
        if ($LASTEXITCODE -ne 0) { throw "$Executable exited with code $LASTEXITCODE." }
    } finally {
        Pop-Location
    }
}

function Invoke-Compose([string[]] $ComposeArgs) {
    Invoke-External -Executable 'docker' -Arguments (@('compose', '-f', $ComposeFile) + $ComposeArgs)
}

function Test-Prerequisites([bool] $WithDocker = $true) {
    foreach ($name in @('dotnet', 'node', $CorepackCommand)) { Assert-Executable $name }
    $sdks = @(& dotnet --list-sdks)
    if ($LASTEXITCODE -ne 0 -or -not ($sdks | Where-Object { $_ -match '^10\.' })) {
        throw '.NET SDK 10 is required.'
    }
    $nodeVersion = ((& node --version) -replace '^v', '')
    if ($LASTEXITCODE -ne 0 -or [version]$nodeVersion -lt [version]'22.0.0') {
        throw 'Node.js 22+ is required.'
    }
    if ($WithDocker) {
        Assert-Executable 'docker'
        Invoke-External -Executable 'docker' -Arguments @('compose', 'version')
    }
    Write-Host "Prerequisites OK: .NET 10, Node $nodeVersion, Corepack$(if ($WithDocker) { ', Docker Compose' })."
}

function Start-Database {
    Invoke-Compose -ComposeArgs @('up', '-d', '--wait', 'postgres')
}

function Apply-DatabaseSchema {
    Start-Database
    Write-Host 'Applying ordered Hub PostgreSQL migrations...'
    Invoke-Compose -ComposeArgs @('run', '--rm', 'migrate')
}

function Install-Monitor {
    Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'install', '--frozen-lockfile') -Directory $MonitorDir
}

function Invoke-Bootstrap {
    Test-Prerequisites
    Apply-DatabaseSchema
    Install-Monitor
    Write-Host 'Distributed development prerequisites are ready.'
}

function Require-HubToken {
    if ([string]::IsNullOrWhiteSpace($env:WFC_HUB_AUTH_TOKEN) -or $env:WFC_HUB_AUTH_TOKEN.Length -lt 24) {
        throw 'Set WFC_HUB_AUTH_TOKEN to a development token with at least 24 characters.'
    }
}

function Set-LocalHubEnvironment {
    Require-HubToken
    $env:WFC_HUB_URL = "http://127.0.0.1:$HubPort"
    $env:WFC_PG = $LocalConnection
    $env:WFC_HUB_PUSH_ENABLED = if ($env:WFC_HUB_PUSH_ENABLED) { $env:WFC_HUB_PUSH_ENABLED } else { 'true' }
    $env:WFC_HUB_MATCHING_ENABLED = if ($env:WFC_HUB_MATCHING_ENABLED) { $env:WFC_HUB_MATCHING_ENABLED } else { 'true' }
    $env:WFC_HUB_MATCHING_ADVERTISE_URL = if ($env:WFC_HUB_MATCHING_ADVERTISE_URL) { $env:WFC_HUB_MATCHING_ADVERTISE_URL } else { $env:WFC_HUB_URL }
    $env:WFC_HUB_MATCHING_PEERS = if ($env:WFC_HUB_MATCHING_PEERS) { $env:WFC_HUB_MATCHING_PEERS } else { $env:WFC_HUB_MATCHING_ADVERTISE_URL }
}

function Set-ProcessorEnvironment {
    Require-HubToken
    if (-not $env:WFC_HUB_URL) { $env:WFC_HUB_URL = "http://127.0.0.1:$HubPort" }
    Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
}

function Set-MonitorEnvironment {
    Require-HubToken
    if (-not $env:WFC_HUB_URL) { $env:WFC_HUB_URL = "http://127.0.0.1:$HubPort" }
    $env:WORKFLOW_HUB_URL = $env:WFC_HUB_URL
    $env:WORKFLOW_HUB_TOKEN = $env:WFC_HUB_AUTH_TOKEN
    $env:ASPNETCORE_URLS = "http://127.0.0.1:$MonitorPort"
    Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
}

function Start-Hub {
    Apply-DatabaseSchema
    Set-LocalHubEnvironment
    Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
        $HubProject, '--urls', "http://127.0.0.1:$HubPort")
}

function Start-Processor {
    Set-ProcessorEnvironment
    Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project', $ProvisionerProject)
}

function Start-Monitor {
    Set-MonitorEnvironment
    Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
        $MonitorProject, '--urls', "http://127.0.0.1:$MonitorPort")
}

function Start-Ui {
    $env:WORKFLOW_MONITOR_API_URL = "http://127.0.0.1:$MonitorPort"
    Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'dev',
        '--host', '127.0.0.1', '--port', "$UiPort") -Directory $MonitorDir
}

function Start-ChildProcess {
    param(
        [Parameter(Mandatory)][string] $Executable,
        [string[]] $Arguments = @(),
        [string] $Directory = $RepoRoot,
        [hashtable] $Environment = @{},
        [string[]] $RemoveEnvironment = @()
    )
    $command = Get-Command $Executable -ErrorAction Stop
    $psi = [System.Diagnostics.ProcessStartInfo]::new()
    $psi.FileName = $command.Source
    $psi.WorkingDirectory = $Directory
    $psi.UseShellExecute = $false
    foreach ($argument in $Arguments) { [void] $psi.ArgumentList.Add($argument) }
    foreach ($name in $RemoveEnvironment) { [void] $psi.Environment.Remove($name) }
    foreach ($name in $Environment.Keys) { $psi.Environment[$name] = [string]$Environment[$name] }
    $process = [System.Diagnostics.Process]::Start($psi)
    if (-not $process) { throw "Unable to launch $Executable" }
    return $process
}

function Stop-ChildProcess([System.Diagnostics.Process] $Process) {
    if ($null -eq $Process) { return }
    try {
        if (-not $Process.HasExited) {
            $Process.Kill($true)
            [void] $Process.WaitForExit(5000)
        }
    } catch [System.InvalidOperationException] {
        # The child exited between HasExited and Kill.
    } finally {
        $Process.Dispose()
    }
}

function Wait-Http([string] $Uri, [int] $TimeoutSeconds = 90) {
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        try {
            $response = Invoke-WebRequest -Uri $Uri -TimeoutSec 3 -SkipHttpErrorCheck
            if ($response.StatusCode -ge 200 -and $response.StatusCode -lt 300) { return }
        } catch {
            # The service may still be starting; retry until the explicit deadline.
        }
        Start-Sleep -Milliseconds 500
    }
    throw "Service did not become ready at $Uri within $TimeoutSeconds seconds."
}

function Start-Development {
    Invoke-Bootstrap
    Set-LocalHubEnvironment
    $hub = $null
    $processor = $null
    $monitor = $null
    $ui = $null
    try {
        $hub = Start-ChildProcess -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
            $HubProject, '--urls', "http://127.0.0.1:$HubPort") -Environment @{
                WFC_HUB_AUTH_TOKEN = $env:WFC_HUB_AUTH_TOKEN
                WFC_PG = $LocalConnection
                WFC_HUB_URL = $env:WFC_HUB_URL
                WFC_HUB_PUSH_ENABLED = $env:WFC_HUB_PUSH_ENABLED
                WFC_HUB_MATCHING_ENABLED = $env:WFC_HUB_MATCHING_ENABLED
                WFC_HUB_MATCHING_ADVERTISE_URL = $env:WFC_HUB_MATCHING_ADVERTISE_URL
                WFC_HUB_MATCHING_PEERS = $env:WFC_HUB_MATCHING_PEERS
            }
        Wait-Http "http://127.0.0.1:$HubPort/health/ready"

        $processorEnvironment = @{
            WFC_HUB_URL = "http://127.0.0.1:$HubPort"
            WFC_HUB_AUTH_TOKEN = $env:WFC_HUB_AUTH_TOKEN
            WFC_HUB_PUSH_ENABLED = 'true'
        }
        $hubDatabaseConnection = $env:WFC_PG
        Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
        try {
            Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
                $ProvisionerProject, '--', '--register-only')
        } finally {
            $env:WFC_PG = $hubDatabaseConnection
        }
        $processor = Start-ChildProcess -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
            $ProvisionerProject) -Environment $processorEnvironment -RemoveEnvironment @('WFC_PG')

        $monitorEnvironment = @{
            WORKFLOW_HUB_URL = "http://127.0.0.1:$HubPort"
            WORKFLOW_HUB_TOKEN = $env:WFC_HUB_AUTH_TOKEN
            ASPNETCORE_URLS = "http://127.0.0.1:$MonitorPort"
        }
        $monitor = Start-ChildProcess -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
            $MonitorProject) -Environment $monitorEnvironment -RemoveEnvironment @('WFC_PG')
        Wait-Http "http://127.0.0.1:$MonitorPort/health/ready"

        $ui = Start-ChildProcess -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'dev',
            '--host', '127.0.0.1', '--port', "$UiPort") -Directory $MonitorDir -Environment @{
                WORKFLOW_MONITOR_API_URL = "http://127.0.0.1:$MonitorPort"
            }
        Write-Host "Hub: http://127.0.0.1:$HubPort | Monitor: http://127.0.0.1:$MonitorPort | UI: http://127.0.0.1:$UiPort/workflows"
        while (-not $hub.HasExited -and -not $processor.HasExited -and -not $monitor.HasExited -and -not $ui.HasExited) {
            Start-Sleep -Milliseconds 500
        }
        throw 'A development service exited. Check its console output.'
    } finally {
        Stop-ChildProcess $ui
        Stop-ChildProcess $monitor
        Stop-ChildProcess $processor
        Stop-ChildProcess $hub
    }
}

function Show-Help {
    Write-Host @'
Workflow Core distributed development — PowerShell 7+
  pwsh ./scripts/dev.ps1 bootstrap   Start the dedicated PostgreSQL service, apply SQL migrations, install Monitor packages
  pwsh ./scripts/dev.ps1 up          Start Hub, registered sample processor, Monitor and UI
  pwsh ./scripts/dev.ps1 hub         Run Hub with local PostgreSQL (set WFC_HUB_AUTH_TOKEN)
  pwsh ./scripts/dev.ps1 processor   Run the DB-free onboarding processor (set WFC_HUB_URL and WFC_HUB_AUTH_TOKEN)
  pwsh ./scripts/dev.ps1 monitor     Run the Hub-only Monitor API host
  pwsh ./scripts/dev.ps1 ui          Run the Monitor UI in Vite
  pwsh ./scripts/dev.ps1 install     Install Monitor packages
  pwsh ./scripts/dev.ps1 test        Run PostgreSQL tests against an explicitly configured isolated WFC_TEST_PG
  pwsh ./scripts/dev.ps1 build       Build Hub, processor, Monitor and UI
  pwsh ./scripts/dev.ps1 check       Type-check and test Monitor topology
  pwsh ./scripts/dev.ps1 db-up       Start the dedicated local PostgreSQL service
  pwsh ./scripts/dev.ps1 db-schema   Apply ordered Hub SQL migrations
  pwsh ./scripts/dev.ps1 db-down     Stop this script's PostgreSQL service and keep its data
  pwsh ./scripts/dev.ps1 db-logs     Tail this script's PostgreSQL logs
  pwsh ./scripts/dev.ps1 clean       Delete Monitor build output and TypeScript cache

Port overrides: -PgPort 55432 -MonitorPort 5000 -UiPort 3000 -HubPort 5100
Environment overrides: PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE.
'@
}

try {
    switch ($Task) {
        'help' { Show-Help }
        'check-tools' { Test-Prerequisites -WithDocker:(-not $SkipDocker) }
        'db-up' { Start-Database }
        'db-schema' { Apply-DatabaseSchema }
        'install' { Install-Monitor }
        'bootstrap' { Invoke-Bootstrap }
        'setup' { Invoke-Bootstrap }
        'up' { Start-Development }
        'dev' { Start-Development }
        'hub' { Start-Hub }
        'processor' { Start-Processor }
        'monitor' { Start-Monitor }
        'ui' { Start-Ui }
        'test' {
            if ([string]::IsNullOrWhiteSpace($env:WFC_TEST_PG)) {
                throw 'Set WFC_TEST_PG to an isolated PostgreSQL database provisioned with current ordered migrations.'
            }
            Invoke-External -Executable 'dotnet' -Arguments @('test', $TestProject, '-c', 'Release')
        }
        'check' {
            Install-Monitor
            Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'check-types') -Directory $MonitorDir
            Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'test:topology') -Directory $MonitorDir
        }
        'build' {
            Install-Monitor
            Invoke-External -Executable 'dotnet' -Arguments @('build', $HubProject, '-c', 'Release')
            Invoke-External -Executable 'dotnet' -Arguments @('build', $ProvisionerProject, '-c', 'Release')
            Invoke-External -Executable 'dotnet' -Arguments @('build', $MonitorProject, '-c', 'Release')
            Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'build') -Directory $MonitorDir
        }
        'db-logs' { Invoke-Compose -ComposeArgs @('logs', '-f', 'postgres') }
        'db-down' { Invoke-Compose -ComposeArgs @('down') }
        'clean' {
            foreach ($generated in @('dist', 'tsconfig.tsbuildinfo')) {
                Remove-Item -LiteralPath (Join-Path $MonitorDir $generated) -Recurse -Force -ErrorAction SilentlyContinue
            }
        }
    }
} catch {
    [Console]::Error.WriteLine("Workflow Core development failed: $($_.Exception.Message)")
    exit 1
}
