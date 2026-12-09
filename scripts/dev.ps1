#Requires -Version 7.0
<#
.SYNOPSIS
  Cross-platform local developer tasks for Workflow Core monitoring.
.EXAMPLE
  pwsh -NoProfile -File ./scripts/dev.ps1 bootstrap
  pwsh -NoProfile -File ./scripts/dev.ps1 up -PgPort 55433 -HubPort 5101
  pwsh -NoProfile -File ./scripts/dev.ps1 db-reset -ConfirmReset
.NOTES
  Windows, macOS and Linux with PowerShell 7+. Requires Docker Compose v2 for
  database tasks, .NET SDK 10, Node.js 22+, and Corepack. GNU Make is optional.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'check-tools', 'bootstrap', 'setup', 'up', 'dev',
        'hub', 'remote-worker', 'provisioner', 'ui', 'install', 'db-up', 'db-schema', 'db-down',
        'db-logs', 'db-reset', 'test', 'build', 'check', 'clean')]
    [string] $Task = 'help',
    [ValidateRange(0, 65535)][int] $PgPort = 0,
    [ValidateRange(0, 65535)][int] $UiPort = 0,
    [ValidateRange(0, 65535)][int] $HubPort = 0,
    [string] $PgUser,
    [string] $PgPassword,
    [string] $PgDatabase,
    [switch] $ConfirmReset,
    # CI runs on macOS/Windows where Docker is not always available.
    [switch] $SkipDocker
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$RepoRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$MonitorDir = Join-Path $RepoRoot 'scaling/monitor'
$ComposeFile = Join-Path $RepoRoot 'scaling/compose.monitor.yaml'
$WorkerProject = Join-Path $RepoRoot 'scaling/sample/onboarding/WorkflowCore.Scaling.Worker/WorkflowCore.Scaling.Worker.csproj'
$HubProject = Join-Path $RepoRoot 'scaling/src/WorkflowCore.Hub.Server/WorkflowCore.Hub.Server.csproj'
$ProvisionerProject = Join-Path $RepoRoot 'scaling/sample/onboarding/WorkflowCore.Provisioner.Host/WorkflowCore.Provisioner.Host.csproj'
$TestProject = Join-Path $RepoRoot 'scaling/tests/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj'
$CorepackCommand = if ($IsWindows) { 'corepack.cmd' } else { 'corepack' }

if ($PgPort -eq 0) { $PgPort = if ($env:PG_PORT) { [int]$env:PG_PORT } else { 55432 } }
if ($UiPort -eq 0) { $UiPort = if ($env:UI_PORT) { [int]$env:UI_PORT } else { 3002 } }
if ($HubPort -eq 0) { $HubPort = if ($env:HUB_PORT) { [int]$env:HUB_PORT } else { 5100 } }
if (-not $PgUser) { $PgUser = if ($env:PG_USER) { $env:PG_USER } else { 'workflow' } }
if (-not $PgPassword) { $PgPassword = if ($env:PG_PASSWORD) { $env:PG_PASSWORD } else { 'workflow_dev_only' } }
if (-not $PgDatabase) { $PgDatabase = if ($env:PG_DATABASE) { $env:PG_DATABASE } else { 'workflow' } }
if ($env:CONFIRM -eq 'reset') { $ConfirmReset = $true }

if (@($PgPort, $UiPort, $HubPort) | Where-Object { $_ -lt 1 }) {
    throw 'Port settings must be in range 1..65535.'
}
foreach ($setting in @(@('PG_PORT', "$PgPort"), @('PG_USER', $PgUser),
    @('PG_PASSWORD', $PgPassword), @('PG_DATABASE', $PgDatabase))) {
    [Environment]::SetEnvironmentVariable($setting[0], $setting[1], 'Process')
}
$LocalConnection = "Host=127.0.0.1;Port=$PgPort;Database=$PgDatabase;Username=$PgUser;Password=$PgPassword"

function Assert-Executable([string] $Name) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Missing required tool '$Name'. See scaling/monitor/README.md."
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
    foreach ($migration in @('002_distributed_runtime.sql', '003_signal_delivery.sql',
        '004_request_dedupe.sql', '005_execution_history.sql', '006_definition_versions.sql',
        '007_hub_gateway.sql', '008_hub_workflows.sql', '009_hub_task_attempts.sql',
        '010_hub_remote_scheduler.sql', '011_hub_monitor_sample.sql', '012_hub_native_runtime.sql',
        '013_activity_policy_revision.sql', '014_hub_work_ready_notifications.sql',
        '015_explicit_activity_ordering.sql', '016_hub_matching_ownership.sql',
        '017_hub_matching_capability_hints.sql',
        '018_hub_matching_partition_ownership.sql', '019_hub_matching_partition_hints.sql',
        '020_hub_reconciliation_indexes.sql', '021_hub_active_task_indexes.sql',
        '022_hub_claim_index_selectivity.sql',
        '024_hub_native_reconcile_tasks.sql')) {
        Write-Host "Applying $migration..."
        Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
            '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', "/migrations/$migration")
    }
    Write-Host 'Applying 029_hub_partition_candidate_indexes.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/029_hub_partition_candidate_indexes.sql')
    Write-Host 'Applying 030_hub_notification_outbox.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/030_hub_notification_outbox.sql')
    # Skip retired index-only migrations 023 and 025-027 on every schema replay.
    Write-Host 'Applying 031_hub_retire_compatibility_claim_indexes.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/031_hub_retire_compatibility_claim_indexes.sql')
    Write-Host 'Applying 032_hub_candidate_task_id_hints.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/032_hub_candidate_task_id_hints.sql')
    Write-Host 'Applying 033_hub_business_compatibility.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/033_hub_business_compatibility.sql')
    Write-Host 'Applying 034_hub_task_admission.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/034_hub_task_admission.sql')
    Write-Host 'Applying 035_hub_ready_notifications.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/035_hub_ready_notifications.sql')
    Write-Host 'Applying 036_hub_lightweight_shard_signals.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/036_hub_lightweight_shard_signals.sql')
    Write-Host 'Applying 037_hub_bound_expired_candidate_pages.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/037_hub_bound_expired_candidate_pages.sql')
    Write-Host 'Applying 038_hub_bound_ready_due_candidate_pages.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/038_hub_bound_ready_due_candidate_pages.sql')
    Write-Host 'Applying 039_hub_retire_task_operations_index.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/039_hub_retire_task_operations_index.sql')
    Write-Host 'Applying 040_hub_remove_exact_task_id_hints.sql...'
    Invoke-Compose -ComposeArgs @('exec', '-T', 'postgres', 'psql', '-U', $PgUser,
        '-d', $PgDatabase, '-v', 'ON_ERROR_STOP=1', '-f', '/migrations/040_hub_remove_exact_task_id_hints.sql')
}

function Install-Monitor {
    Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'install', '--frozen-lockfile') -Directory $MonitorDir
    $localEnv = Join-Path $MonitorDir '.env.local'
    if (-not (Test-Path $localEnv)) {
        Copy-Item -LiteralPath (Join-Path $MonitorDir '.env.example') -Destination $localEnv
        Write-Host 'Created scaling/monitor/.env.local'
    }
}

function Invoke-Bootstrap {
    Test-Prerequisites
    Apply-DatabaseSchema
    Install-Monitor
    Write-Host 'Bootstrap complete.'
}

function Set-LocalHubEnvironment {
    if (-not $env:WFC_HUB_AUTH_TOKEN -or $env:WFC_HUB_AUTH_TOKEN.Length -lt 24) {
        throw 'Set WFC_HUB_AUTH_TOKEN (24+ characters) for the local Hub.'
    }
    $env:WFC_HUB_URL ??= "http://127.0.0.1:$HubPort"
    $env:WFC_HUB_PUSH_ENABLED ??= 'true'
    $env:WFC_HUB_MATCHING_ENABLED ??= 'true'
    $env:WFC_HUB_MATCHING_CANDIDATES_ENABLED ??= 'true'
    $env:WFC_HUB_MATCHING_PARTITIONS ??= '4'
    $env:WFC_HUB_MATCHING_ADVERTISE_URL ??= "http://127.0.0.1:$HubPort"
    $env:WFC_HUB_MATCHING_PEERS ??= $env:WFC_HUB_MATCHING_ADVERTISE_URL
    $env:WFC_HUB_PUSH_TRUSTED_OWNERS ??= $env:WFC_HUB_MATCHING_ADVERTISE_URL
    $env:WFC_HUB_ALLOW_INSECURE_HTTP ??= 'true'
    $env:WORKFLOW_HUB_URL ??= $env:WFC_HUB_URL
    $env:WORKFLOW_HUB_TOKEN ??= $env:WFC_HUB_AUTH_TOKEN
}

function Start-Hub {
    Set-LocalHubEnvironment
    Apply-DatabaseSchema
    $env:WFC_PG = $LocalConnection
    Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
        $HubProject, '--urls', "http://127.0.0.1:$HubPort")
}

function Start-RemoteWorker {
    if (-not $env:WFC_HUB_AUTH_TOKEN) { throw 'Set WFC_HUB_AUTH_TOKEN' }
    if (-not $env:WFC_HUB_URL) { $env:WFC_HUB_URL = "http://127.0.0.1:$HubPort" }
    Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
    Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project', $WorkerProject)
}

function Start-Ui {
    Install-Monitor
    Set-LocalHubEnvironment
    Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
    Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'dev',
        '--hostname', '127.0.0.1', '--port', "$UiPort") -Directory $MonitorDir
}

# Start both programs without Unix shell operators or package-manager subprocesses.
function Start-ChildProcess([string] $Executable, [string[]] $Arguments,
    [string] $Directory) {
    $command = Get-Command $Executable -ErrorAction Stop
    $psi = [System.Diagnostics.ProcessStartInfo]::new()
    $psi.FileName = $command.Source
    $psi.WorkingDirectory = $Directory
    $psi.UseShellExecute = $false
    foreach ($argument in $Arguments) { [void] $psi.ArgumentList.Add($argument) }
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

function Start-Development {
    Set-LocalHubEnvironment
    Invoke-Bootstrap
    Write-Host "Hub: http://127.0.0.1:$HubPort | Dashboard: http://127.0.0.1:$UiPort/workflows"
    $hub = $null
    $processor = $null
    $ui = $null
    try {
        $env:WFC_PG = $LocalConnection
        $hub = Start-ChildProcess -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
            $HubProject, '--urls', "http://127.0.0.1:$HubPort") -Directory $RepoRoot
        # Only the Hub child inherits database credentials.
        Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
        $ready = $false
        for ($i = 0; $i -lt 90; $i++) {
            if ($hub.HasExited) { throw 'Hub exited before readiness.' }
            try {
                $response = Invoke-WebRequest -Uri "http://127.0.0.1:$HubPort/health/ready" -TimeoutSec 2
                if ($response.StatusCode -eq 200) { $ready = $true; break }
            } catch { Start-Sleep -Seconds 1 }
        }
        if (-not $ready) { throw 'Hub did not become ready.' }
        $processor = Start-ChildProcess -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project',
            $ProvisionerProject) -Directory $RepoRoot
        $nextCli = Join-Path $MonitorDir 'node_modules/next/dist/bin/next'
        if (-not (Test-Path $nextCli)) { throw "Missing Next.js CLI: $nextCli" }
        $ui = Start-ChildProcess -Executable 'node' -Arguments @($nextCli, 'dev', '--hostname', '127.0.0.1',
            '--port', "$UiPort") -Directory $MonitorDir
        while (-not $hub.HasExited -and -not $processor.HasExited -and -not $ui.HasExited) {
            Start-Sleep -Milliseconds 500
        }
        throw 'A development process exited. Check its console output.'
    } finally {
        Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
        Stop-ChildProcess $ui
        Stop-ChildProcess $processor
        Stop-ChildProcess $hub
    }
}

function Show-Help {
    Write-Host @'
Workflow Core Hub — PowerShell 7+ (Windows, macOS, Linux)
  Set WFC_HUB_AUTH_TOKEN to a local token of at least 24 characters.
  pwsh ./scripts/dev.ps1 bootstrap   PostgreSQL + SQL migrations + pnpm
  pwsh ./scripts/dev.ps1 up          Bootstrap and start Hub + native Provisioner + UI
  pwsh ./scripts/dev.ps1 dev         Alias for up
  pwsh ./scripts/dev.ps1 hub         Run standalone REST+SSE Hub
  pwsh ./scripts/dev.ps1 provisioner Run native workflow/activity Provisioner (no DB)
  pwsh ./scripts/dev.ps1 remote-worker  Compatibility Hub activity worker (no DB)
  pwsh ./scripts/dev.ps1 ui          Run Next.js dashboard only
  pwsh ./scripts/dev.ps1 test        PostgreSQL integration tests
  pwsh ./scripts/dev.ps1 build       Build scaling solution and Next.js
  pwsh ./scripts/dev.ps1 check       Type-check Next.js
  pwsh ./scripts/dev.ps1 db-up       Start PostgreSQL 17
  pwsh ./scripts/dev.ps1 db-schema   Apply SQL migrations (legacy tables retained)
  pwsh ./scripts/dev.ps1 db-down     Stop PostgreSQL (keep data)
  pwsh ./scripts/dev.ps1 db-logs     Tail PostgreSQL logs
  pwsh ./scripts/dev.ps1 db-reset -ConfirmReset    DELETE local DB volume
  pwsh ./scripts/dev.ps1 clean       Delete Next.js build cache

Port overrides: -PgPort 55433 -UiPort 3001 -HubPort 5101
Environment overrides: PG_PORT, PG_USER, PG_PASSWORD, PG_DATABASE, UI_PORT, HUB_PORT.
The root Makefile is reserved for the observability owner-recovery stack.
'@
}

try {
    switch ($Task) {
        'help'        { Show-Help }
        'check-tools' { Test-Prerequisites -WithDocker:(-not $SkipDocker) }
        'db-up'       { Start-Database }

        'db-schema'   { Apply-DatabaseSchema }
        'install'     { Install-Monitor }
        'bootstrap'   { Invoke-Bootstrap }
        'setup'       { Invoke-Bootstrap }
        'up'          { Start-Development }
        'dev'         { Start-Development }

        'hub'         { Start-Hub }
        'remote-worker' { Start-RemoteWorker }
        'provisioner' {
            Set-LocalHubEnvironment
            Remove-Item Env:WFC_PG -ErrorAction SilentlyContinue
            $env:WFC_HUB_PUSH_ENABLED ??= 'true'
            Invoke-External -Executable 'dotnet' -Arguments @('run', '--no-launch-profile', '--project', $ProvisionerProject)
        }
        'ui'          { Start-Ui }
        'test' {
            Apply-DatabaseSchema
            $env:WFC_TEST_PG = $LocalConnection
            Invoke-External -Executable 'dotnet' -Arguments @('test', $TestProject, '-c', 'Release')
        }
        'check' {
            Install-Monitor
            Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'check-types') -Directory $MonitorDir
        }
        'build' {
            Install-Monitor
            Invoke-External -Executable 'dotnet' -Arguments @('build', 'scaling/WorkflowCore.Scaling.slnx', '-c', 'Release')
            Invoke-External -Executable $CorepackCommand -Arguments @('pnpm', 'run', 'build') -Directory $MonitorDir
        }
        'db-logs' { Invoke-Compose -ComposeArgs @('logs', '-f', 'postgres') }
        'db-down' { Invoke-Compose -ComposeArgs @('down') }
        'db-reset' {
            if (-not $ConfirmReset) {
                throw 'Refusing to delete local PostgreSQL. Pass -ConfirmReset or use make db-reset CONFIRM=reset.'
            }
            Invoke-Compose -ComposeArgs @('down', '-v')
            Write-Host 'Local PostgreSQL data deleted.'
        }
        'clean' {
            foreach ($generated in @('.next', 'tsconfig.tsbuildinfo')) {
                Remove-Item -LiteralPath (Join-Path $MonitorDir $generated) -Recurse -Force -ErrorAction SilentlyContinue
            }
        }
    }
} catch {
    [Console]::Error.WriteLine("Workflow Core setup failed: $($_.Exception.Message)")
    exit 1
}
