#Requires -Version 7.0
[CmdletBinding()]
param(
    [ValidateSet('help','setup','config','build','up','ps','logs','down','clean','db-test','smoke-test','stress-test','test','test-4k','fault-test')]
    [string]$Task = 'help',
    [string]$Project = '',
    [ValidateSet('dotnet','go')][string]$ProcessorMode = 'dotnet',
    [string]$ComposeFile = 'scaling/observability/compose.yaml',
    [string]$EnvFile = 'scaling/observability/.env',
    [ValidateRange(0,65200)][int]$PortBase = 0,
    [ValidateRange(1,64)][int]$Processors = 4,
    [string]$Results = 'artifacts/owner-recovery',
    [string]$Python = 'python',
    [string]$Filter = '',
    [ValidateSet('both','hub','hub-2')][string]$Victim = 'both',
    [ValidateSet('both','idle','busy')][string]$Mode = 'both',
    [ValidateRange(1,10)][int]$Repeat = 1,
    [ValidateSet('unordered','partition')][string]$StressMode = 'unordered',
    [ValidateRange(1,1000000)][int]$Count = 300,
    [ValidateRange(1,10000)][int]$Vus = 60,
    [ValidateRange(15,7200)][int]$TimeoutSeconds = 600
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
if ($Task -eq 'help') {
    Write-Host @'
Owner recovery on the existing observability stack:
  make ups-4                          Build/start the same baseline with 4 processors
  make ups-16                         Build/start the primary 16-processor stack
  make obs-config                     Inspect the resolved Compose configuration
  make obs-ps / obs-logs / obs-down   Inspect, log or stop the same stack (keep data)
  make obs-clean                     Stop the stack and delete its Compose volumes
  make obs-test-4k                    Run 4,000 workflows / 100 VUs + durable audit
  make obs-test                       Run the 16,000-workflow durable audit
  make obs-matcher-failover            Run candidate/SSE owner-failure windows

Create the env file with make obs-setup. Additional tasks are available directly:
  pwsh -NoProfile -File scripts/owner-recovery.ps1 smoke-test
  # Legacy candidate/SSE fault-test requires explicit SSE + owner mode.
  # The default distributed gRPC lifecycle suite is in GitHub Actions.
Use -Processors, -ComposeFile, -EnvFile, and other script parameters as needed.
Go mode uses its own project, port base, Compose overlay, and native worker service.
'@
    exit 0
}
Set-Location -LiteralPath $root
if ($Task -eq 'setup') {
    if (Test-Path -LiteralPath $EnvFile) { Write-Host "Keeping existing $EnvFile" }
    else {
        Copy-Item -LiteralPath scaling/observability/.env.example -Destination $EnvFile
        Write-Host "Created $EnvFile with local development defaults."
    }
    exit 0
}
if (!(Test-Path -LiteralPath $EnvFile)) { throw 'Run make obs-setup first' }
# Same literal defaults as GNU Make. Preserve explicit environment overrides.
$profilePath = Join-Path $root 'scaling/observability/golden.mk'
$profileCount = 0
foreach ($line in Get-Content -LiteralPath $profilePath) {
    if ($line -match '^\$\(GOLDEN_TARGETS\): export ([A-Z0-9_]+) \?= (.*)$') {
        $name = $Matches[1]
        $value = $Matches[2]
        if ($null -eq [Environment]::GetEnvironmentVariable($name, 'Process')) {
            [Environment]::SetEnvironmentVariable($name, $value, 'Process')
        }
        $profileCount++
    }
}
if ($profileCount -lt 30) { throw 'Invalid or incomplete golden.mk profile' }
$baseFile = (Resolve-Path -LiteralPath $ComposeFile).Path
if (!$Project) {
    # Same worktree identity as scaling/observability/compose.ps1: one runtime stack.
    $identityPath = if ($IsWindows) { $root.ToLowerInvariant() } else { $root }
    $bytes = [Text.Encoding]::UTF8.GetBytes($identityPath)
    $suffix = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($bytes)).Substring(0,16).ToLowerInvariant()
    $Project = "workflow-hub-observability-$suffix"
    if ($ProcessorMode -eq 'go') { $Project += '-go' }
}
if ($Project -notmatch '^[a-z0-9][a-z0-9-]{1,47}$') { throw 'Use a lowercase Docker-safe project name (2-48 characters)' }
$testProject = "$Project-owner-tests"
$resultsPath = [IO.Path]::GetFullPath($Results, $root)
New-Item -ItemType Directory -Path (Join-Path $resultsPath 'tests') -Force | Out-Null
$env:WFC_OBSERVABILITY_PROJECT = $Project
$env:OBS_PROCESSORS = "$Processors"
$env:OWNER_RECOVERY_RESULTS = $resultsPath.Replace('\','/')
if ($PortBase) {
    if ($PortBase -lt 1024) { throw 'A nonzero port base must be >=1024' }
    $env:HUB_PORT = "$PortBase"
    $env:HUB2_PORT = "$($PortBase + 1)"
    $env:HUB_LB_PORT = "$($PortBase + 10)"
    $env:WFC_WORKER_PUBLIC_PORT = "$($PortBase + 11)"
    $env:GRAFANA_PORT = "$($PortBase + 20)"
    $env:MONITOR_PORT = "$($PortBase + 21)"
    $env:PROMETHEUS_PORT = "$($PortBase + 30)"
    $env:TEMPO_PORT = "$($PortBase + 40)"
    $env:OTLP_HTTP_PORT = "$($PortBase + 50)"
    $env:OWNER_METRICS_PORT = "$($PortBase + 89)"
}
$files = @('-f',$baseFile,'-f','scaling/observability/compose.matching-ha.yaml',
    '-f','scaling/observability/compose.matching-shards.yaml','-f','scaling/observability/compose.owner-recovery.yaml',
    '--env-file',$EnvFile)
if ($ProcessorMode -eq 'go') {
    if ($PortBase -lt 1024) { throw 'Go mode requires a distinct, explicit port base >=1024 (default: 15100)' }
    if ($env:WFC_HUB_CONNECTIVITY_MODE -ne 'distributed' -or $env:WFC_HUB_TRANSPORT -ne 'grpc') { throw 'Go mode requires distributed connectivity and gRPC transport' }
    if ($Project -notmatch '-go$') { throw 'Go mode requires a worktree-specific Go project name ending in -go; do not reuse the .NET project' }
    $env:WFC_CONNECTIVITY_CERT_DIR = (Join-Path $root "artifacts/connectivity-certs/$Project").Replace('\','/')
    & $Python scaling/observability/benchmark/connectivity_certs.py $env:WFC_CONNECTIVITY_CERT_DIR
    if ($LASTEXITCODE) { throw 'Failed to prepare worker mTLS certificates (OpenSSL required)' }
    $files += @('--profile','offboarding-k6','-f','scaling/observability/compose.connectivity.yaml','-f','scaling/observability/compose.go-offboarding.yaml')
} else {
    $files += @('--profile','offboarding-load','--profile','policy-k6','--profile','owner-tests')
}
if ($ProcessorMode -eq 'dotnet' -and $env:WFC_HUB_CONNECTIVITY_MODE -eq 'distributed') {
    if ($env:WFC_HUB_TRANSPORT -ne 'grpc') { throw 'Distributed connectivity requires WFC_HUB_TRANSPORT=grpc' }
    $env:WFC_CONNECTIVITY_CERT_DIR = (Join-Path $root "artifacts/connectivity-certs/$Project").Replace('\','/')
    & $Python scaling/observability/benchmark/connectivity_certs.py $env:WFC_CONNECTIVITY_CERT_DIR
    if ($LASTEXITCODE) { throw 'Failed to prepare isolated lab certificates (openssl required)' }
    $files += @('-f','scaling/observability/compose.connectivity.yaml')
}
$composeArgs = @('compose','--project-name',$Project) + $files
$testComposeArgs = @('compose','--project-name',$testProject) + $files
function Invoke-Compose {
    & docker @composeArgs @args
    if ($LASTEXITCODE) { throw "Docker Compose failed ($LASTEXITCODE): $args" }
}
function Invoke-TestCompose {
    & docker @testComposeArgs @args
    if ($LASTEXITCODE) { throw "Test Compose failed ($LASTEXITCODE): $args" }
}
function Assert-Project([string]$Name) {
    $ids = @(& docker ps -aq --filter "label=com.docker.compose.project=$Name")
    if ($LASTEXITCODE) { throw 'Cannot inspect Docker project' }
    foreach ($id in $ids) {
        $configFiles = & docker inspect --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' $id
        $first = $configFiles.Split(',')[0].Replace('\','/')
        $expected = $baseFile.Replace('\','/')
        if ($IsWindows) { $first = $first.ToLowerInvariant(); $expected = $expected.ToLowerInvariant() }
        if ($LASTEXITCODE -or $first -ne $expected) { throw "Project $Name contains a container from another Compose base" }
    }
}
Assert-Project $Project
Assert-Project $testProject
$modelRaw = & docker @composeArgs config --format json
if ($LASTEXITCODE) { throw 'Invalid observability Compose configuration' }
$model = $modelRaw | ConvertFrom-Json
function Port([string]$Service, [int]$Target) {
    return [int](@($model.services.$Service.ports | Where-Object target -EQ $Target)[0].published)
}
$hubPort = Port hub 5100
$hub2Port = Port hub-2 5100
$lbPort = Port hub-lb 5100
$metricsPort = Port otel-collector 9464
$grafanaPort = Port grafana 3000
$prometheusPort = Port prometheus 9090
$pgUser = [string]$model.services.postgres.environment.POSTGRES_USER
$pgDatabase = [string]$model.services.postgres.environment.POSTGRES_DB
$env:OWNER_RECOVERY_TOKEN = [string]$model.services.hub.environment.WFC_HUB_AUTH_TOKEN
function Invoke-Lab {
    & $Python scaling/observability/benchmark/owner_recovery_lab.py @args --project $Project --compose-project $Project --observability --compose-base-file $baseFile `
        --hub-port $hubPort --hub2-port $hub2Port --lb-port $lbPort --metrics-port $metricsPort `
        --db-user $pgUser --database $pgDatabase --evidence-dir $runPath
    if ($LASTEXITCODE) { throw "Ownership lab failed ($LASTEXITCODE): $args" }
}
function Audit-Lab {
    & $Python scaling/observability/benchmark/analyze_owner_recovery.py --evidence-dir $runPath
    if ($LASTEXITCODE) { throw 'Durable workflow/fault audit failed' }
}
function Wait-LabReady {
    $ready = $false
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        try {
            $defs = Invoke-RestMethod "http://127.0.0.1:$lbPort/api/hub/definitions" -Headers @{Authorization="Bearer $env:OWNER_RECOVERY_TOKEN"} -TimeoutSec 3
            if ($ProcessorMode -eq 'go') {
                $ready = @($defs | Where-Object { $_.hubId -eq 'offboarding' -and $_.definitionId -eq 'tenant-offboarding-fast' -and $_.version -eq 1 }).Count -eq 1
                if ($ready) {
                    $json = & docker @composeArgs ps --format json go-processor
                    $workers = @($json | ForEach-Object { if ($_ -match '^\s*\{') { $_ | ConvertFrom-Json } })
                    $ready = $workers.Count -eq 4 -and @($workers | Where-Object { $_.State -notmatch '^running' }).Count -eq 0
                    if ($ready) {
                        $liveSessions = 0
                        foreach ($worker in $workers) {
                            $workerId = [string]$worker.ID
                            if (!$workerId) { continue }
                            # A single light run can push the attach message out of the log tail.
                            $startedAt = & docker inspect --format '{{.State.StartedAt}}' $workerId
                            if ($LASTEXITCODE -ne 0 -or !$startedAt) { continue }
                            $attached = & docker logs --since $startedAt $workerId 2>&1 | Select-String -Quiet -SimpleMatch 'Go worker attached'
                            if ($attached) { $liveSessions++ }
                        }
                        $ready = $liveSessions -eq 4
                    }
                }
            } else {
                $ready = @($defs | Where-Object { $_.hubId -eq 'policy-benchmark' -and $_.definitionId -in @('policy-unordered','policy-partition-routed') }).Count -eq 2
            }
            if ($ready) { break }
        } catch { }
        Start-Sleep -Seconds 1
    }
    if (!$ready) { throw "Processor readiness timed out for $ProcessorMode mode; inspect the selected processor and Hub logs with the matching *-obs-logs target" }
}
function Start-Lab {
    $processorService = if ($ProcessorMode -eq 'go') { 'go-processor' } else { 'processor' }
    Invoke-Compose build hub hub-2 $processorService monitor
    Invoke-Compose up -d --wait postgres otel-collector prometheus tempo loki grafana postgres-process-exporter
    Invoke-Compose stop hub hub-2
    Invoke-Compose stop $processorService
    Invoke-Compose run --rm --no-deps migrate
    Invoke-Compose up -d --no-deps --force-recreate --wait hub hub-2
    Invoke-Compose up -d --no-deps --wait hub-lb monitor
    if ($env:WFC_HUB_CONNECTIVITY_MODE -eq 'distributed') { Invoke-Compose up -d --no-deps --force-recreate --wait worker-lb }
    Invoke-Compose up -d --no-deps --force-recreate --wait --scale "$processorService=$Processors" $processorService
    Wait-LabReady
    if ($ProcessorMode -eq 'go') { Test-K6 offboarding 1 1 }
    $monitorPort = Port monitor 3000
    Write-Host "Hub: http://127.0.0.1:$lbPort; Monitor: http://127.0.0.1:$monitorPort; Grafana: http://127.0.0.1:$grafanaPort; Prometheus: http://127.0.0.1:$prometheusPort"
}
function Test-Database {
    Invoke-TestCompose build tests
    Invoke-TestCompose up -d --wait postgres
    Invoke-TestCompose run --rm --no-deps migrate
    $outputId = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfff') + '-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
    $testArgs = @('run','--rm','--no-deps','tests','--results-directory',"/results/$outputId")
    if ($Filter) { $testArgs += @('--filter',$Filter) }
    Invoke-TestCompose @testArgs
    $trxPath = Join-Path $resultsPath "tests/$outputId/owner-recovery.trx"
    if (!(Test-Path -LiteralPath $trxPath)) { throw 'Test runner produced no TRX result' }
    [xml]$trx = Get-Content -Raw -LiteralPath $trxPath
    $counts = $trx.TestRun.ResultSummary.Counters
    if ([int]$counts.executed -lt 1 -or [int]$counts.failed -gt 0) { throw 'Database run failed or executed zero tests; check filter and TRX' }
    Write-Host "Configured database tests: $($counts.passed) passed / $($counts.executed) executed. TRX: $trxPath"
}
function Test-K6([string]$Workload, [int]$Total, [int]$VirtualUsers = $Vus) {
    $label = "k6-$Workload-$runId"
    $cohortPath = Join-Path $runPath $label
    New-Item -ItemType Directory -Path $cohortPath | Out-Null
    if ($ProcessorMode -eq 'go') {
        Invoke-Compose run --rm --no-deps -v "$($cohortPath.Replace('\','/')):/results" `
            -e "K6_OFFBOARD_COUNT=$Total" -e "K6_OFFBOARD_VUS=$([Math]::Min($Total,$VirtualUsers))" `
            -e "K6_OFFBOARD_RUN_ID=$label" -e "K6_OFFBOARD_TIMEOUT_SECONDS=$TimeoutSeconds" `
            -e "K6_OFFBOARD_PROCESSOR_REPLICAS=$Processors" k6-offboarding
    } else {
        Invoke-Compose run --rm --no-deps -v "$($cohortPath.Replace('\','/')):/results" `
            -e "K6_POLICY_MODE=$Workload" -e "K6_POLICY_COUNT=$Total" -e "K6_POLICY_VUS=$([Math]::Min($Total,$VirtualUsers))" `
            -e "K6_POLICY_RUN_ID=$label" -e "K6_POLICY_TIMEOUT_SECONDS=$TimeoutSeconds" k6-policy
    }
    if ($ProcessorMode -eq 'dotnet') {
        Invoke-Lab export --label $label --count $Total
        Audit-Lab
    }
}
if ($Task -in @('smoke-test','stress-test','test','test-4k','fault-test') -or ($Task -eq 'up' -and $ProcessorMode -eq 'go')) {
    & $Python --version
    if ($LASTEXITCODE) { throw 'Python is required for durable evidence audits' }
    $runId = ([DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfff') + '-' + [Guid]::NewGuid().ToString('N').Substring(0,8)).ToLowerInvariant()
    $runPath = Join-Path $resultsPath $runId
    New-Item -ItemType Directory -Path $runPath | Out-Null
    [ordered]@{ utc=[DateTime]::UtcNow.ToString('o'); project=$Project; task=$Task; commit=(& git rev-parse HEAD); status=@(& git status --short) } |
        ConvertTo-Json -Depth 4 | Set-Content -Encoding utf8 (Join-Path $runPath 'source.json')
    Write-Host "Evidence: $runPath"
}
switch ($Task) {
    config {
        $configRaw = & docker @composeArgs config --format json
        if ($LASTEXITCODE) { throw 'Invalid observability Compose configuration' }
        $safeConfig = $configRaw | ConvertFrom-Json
        function Redact-Config($value) {
            if ($value -is [System.Management.Automation.PSCustomObject]) {
                foreach ($entry in $value.PSObject.Properties) {
                    if ($entry.Name -match '(?i)(token|password|secret|private.?key|(^|_)pg($|_)|connection(string)?)') { $entry.Value = '[REDACTED]' }
                    else { Redact-Config $entry.Value }
                }
            } elseif ($value -is [System.Array]) {
                foreach ($item in $value) { Redact-Config $item }
            }
        }
        Redact-Config $safeConfig
        $safeConfig | ConvertTo-Json -Depth 100
    }
    build { Invoke-Compose build hub hub-2 processor monitor; Invoke-TestCompose build tests }
    up { Start-Lab }
    ps { Invoke-Compose ps -a; Invoke-TestCompose ps -a }
    logs { $service = if ($ProcessorMode -eq 'go') { 'go-processor' } else { 'processor' }; Invoke-Compose logs --tail=100 hub hub-2 $service hub-lb postgres otel-collector grafana prometheus }
    down { Invoke-Compose down; Invoke-TestCompose down }
    clean { Invoke-Compose down --volumes --remove-orphans; Invoke-TestCompose down --volumes --remove-orphans }
    db-test { Test-Database }
    smoke-test { Wait-LabReady; if ($ProcessorMode -eq 'go') { Test-K6 offboarding 100 10 } else { Test-K6 unordered 40; Test-K6 partition 40 } }
    stress-test { Wait-LabReady; if ($ProcessorMode -eq 'go') { Test-K6 offboarding $Count $Vus } else { Test-K6 $StressMode $Count } }
    test { Wait-LabReady; Test-K6 unordered 40; Test-K6 partition 40 }
    test-4k { Wait-LabReady; Test-K6 $StressMode 4000 100 }
    fault-test {
        Start-Lab
        $victims = if ($Victim -eq 'both') { @('hub','hub-2') } else { @($Victim) }
        $modes = if ($Mode -eq 'both') { @('idle','busy') } else { @($Mode) }
        for ($trial = 1; $trial -le $Repeat; $trial++) {
            foreach ($target in $victims) {
                foreach ($laneMode in $modes) {
                    Invoke-Compose stop processor hub hub-2
                    Invoke-Compose up -d --no-deps --wait hub hub-2 hub-lb
                    Invoke-Compose up -d --no-deps --wait --scale "processor=$Processors" processor
                    $faultArgs = @('experiment','--label',"modified-compose-$target-$laneMode-$trial-$runId",'--victim',$target,'--seconds','85')
                    if ($laneMode -eq 'busy') { $faultArgs += '--busy' }
                    Invoke-Lab @faultArgs
                    Audit-Lab
                }
            }
        }
    }
}
