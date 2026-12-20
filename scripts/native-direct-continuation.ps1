# Isolated PostgreSQL persistence benchmark; never uses an existing database.
[CmdletBinding()]
param(
    [ValidateRange(32,16000)][int]$Count = 1000,
    [ValidateRange(1,64)][int]$Concurrency = 16,
    [string]$Results = 'artifacts/native-direct-continuation'
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed (exit $LASTEXITCODE): $($Arguments[0])" }
}
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$runId = (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$container = "wfc-direct-bench-$runId"
$created = $false
$project = Join-Path $root 'scaling/benchmarks/native-direct-continuation/NativeDirectContinuation.csproj'
$envKeys = @('WFC_TEST_PG','BENCH_COUNT','BENCH_CONCURRENCY','BENCH_REPORT','BENCH_POSTGRES_CONTAINER')
$savedEnv = @{}
foreach ($key in $envKeys) { $savedEnv[$key] = [Environment]::GetEnvironmentVariable($key) }
Push-Location $root
try {
    if (-not [IO.Path]::IsPathRooted($Results)) { $Results = Join-Path $root $Results }
    $out = Join-Path $Results $runId
    New-Item -ItemType Directory -Path $out -Force | Out-Null
    $report = Join-Path $out 'direct-continuation.json'
    $log = Join-Path $out 'benchmark.log'
    Write-Host "Benchmark: $Count workflows/arm, $Concurrency callers, ABBA. Output: $out"
    Invoke-Checked docker @('info','--format','{{.ServerVersion}}')
    Invoke-Checked dotnet @('build',$project,'-c','Release','--nologo')
    # Unique container name, automatically allocated loopback port, no shared volumes.
    Invoke-Checked docker @('run','-d','--rm','--name',$container,
        '-p','127.0.0.1::5432','-e','POSTGRES_USER=workflow',
        '-e','POSTGRES_PASSWORD=workflow_dev_only','-e','POSTGRES_DB=workflow','postgres:17')
    $created = $true
    $ready = $false
    for ($i=0; $i -lt 90; $i++) {
        # TCP avoids mistaking the temporary initdb Unix socket for the final server.
        & docker exec $container pg_isready -h 127.0.0.1 -U workflow -d workflow 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw 'Disposable PostgreSQL did not become ready' }
    $mapping = (& docker port $container '5432/tcp' | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $mapping -notmatch '^127\.0\.0\.1:(\d+)$') {
        throw "Unexpected PostgreSQL port mapping: $mapping"
    }
    $port = [int]$Matches[1]
    # Use the exact CI migration order; copy original SQL without recoding.
    $migrations = @(
        '002_distributed_runtime.sql',
        '003_signal_delivery.sql',
        '004_request_dedupe.sql',
        '005_execution_history.sql',
        '006_definition_versions.sql',
        '007_hub_gateway.sql',
        '008_hub_workflows.sql',
        '009_hub_task_attempts.sql',
        '010_hub_remote_scheduler.sql',
        '011_hub_monitor_sample.sql',
        '012_hub_native_runtime.sql',
        '013_activity_policy_revision.sql',
        '014_hub_work_ready_notifications.sql',
        '015_explicit_activity_ordering.sql',
        '016_hub_matching_ownership.sql',
        '017_hub_matching_capability_hints.sql',
        '018_hub_matching_partition_ownership.sql',
        '019_hub_matching_partition_hints.sql',
        '020_hub_reconciliation_indexes.sql',
        '021_hub_active_task_indexes.sql',
        '022_hub_claim_index_selectivity.sql',
        '024_hub_native_reconcile_tasks.sql',
        '028_hub_claim_shard4_ready.sql',
        '029_hub_partition_candidate_indexes.sql',
        '030_hub_notification_outbox.sql',
        '031_hub_retire_compatibility_claim_indexes.sql',
        '032_hub_candidate_task_id_hints.sql',
        '033_hub_business_compatibility.sql',
        '034_hub_task_admission.sql',
        '035_hub_ready_notifications.sql',
        '036_hub_lightweight_shard_signals.sql',
        '037_hub_bound_expired_candidate_pages.sql',
        '038_hub_bound_ready_due_candidate_pages.sql',
        '039_hub_retire_task_operations_index.sql',
        '040_hub_remove_exact_task_id_hints.sql',
        '041_hub_processor_affinity.sql',
        '042_hub_affinity_lease_fence.sql',
        '043_hub_extended_affinity.sql'
    )
    Invoke-Checked docker @('cp',(Join-Path $root 'scaling/sql'),($container + ':/tmp/wfc-sql'))
    $psql = @('exec',$container,'psql','-U','workflow','-d','workflow','-v','ON_ERROR_STOP=1')
    foreach ($migration in $migrations) { $psql += @('-f',"/tmp/wfc-sql/$migration") }
    Invoke-Checked docker $psql

    $env:WFC_TEST_PG = "Host=127.0.0.1;Port=$port;Database=workflow;Username=workflow;Password=workflow_dev_only"
    $env:BENCH_COUNT = "$Count"
    $env:BENCH_CONCURRENCY = "$Concurrency"
    $env:BENCH_REPORT = $report
    $env:BENCH_POSTGRES_CONTAINER = $container
    & dotnet run --no-build -c Release --project $project 2>&1 | Tee-Object -FilePath $log
    if ($LASTEXITCODE -ne 0) { throw "Benchmark failed (exit $LASTEXITCODE). See $log" }

    $r = Get-Content -Raw -LiteralPath $report | ConvertFrom-Json
    $rows = @($r.results)
    if ($rows.Count -ne 4 -or ($rows.mode -join ',') -ne 'control,direct,direct,control') {
        throw 'Invalid benchmark sequence'
    }
    foreach ($row in $rows) {
        if ($row.count -ne $Count -or $row.completed -ne $Count -or
            @($row.verified).Count -ne 7 -or @($row.verified | Where-Object { $_ -ne $Count }).Count -ne 0 -or
            ($row.mode -eq 'direct' -and ($row.granted -ne $Count -or $row.fallback -ne 0))) {
            throw 'Benchmark durability or direct-hit verification failed'
        }
    }
    $a = @($rows | Where-Object mode -eq 'control')
    $b = @($rows | Where-Object mode -eq 'direct')
    $lines = @('# Direct continuation persistence A/B','',
        "$Count workflows per arm; $Concurrency concurrent callers; ABBA; correctness probes passed.",
        '', '| Metric | Control | Direct | Change |','|---|---:|---:|---:|')
    $culture = [Globalization.CultureInfo]::InvariantCulture
    foreach ($metric in @('throughputPerSecond','p50Ms','p95Ms','p99Ms','pgCpuMsPerWorkflow',
        'walBytesPerWorkflow','pgTransactionsPerWorkflow','pgBlockHitsPerWorkflow')) {
        $x = [double](($a | Measure-Object -Property $metric -Average).Average)
        $y = [double](($b | Measure-Object -Property $metric -Average).Average)
        $change = if ($x -ne 0) { (($y/$x-1)*100).ToString('+0.0;-0.0;0.0',$culture)+'%' } else { 'n/a' }
        $lines += ('| {0} | {1} | {2} | {3} |' -f $metric,$x.ToString('F3',$culture),$y.ToString('F3',$culture),$change)
    }
    $lines += @('', 'Persistence microbenchmark only: no live SSE, real worker capacity, matching-owner routing, or business activity execution.')
    $lines | Set-Content -LiteralPath (Join-Path $out 'summary.md') -Encoding utf8
    $lines | Write-Output
    Write-Host "Results: $out"
}
finally {
    foreach ($key in $envKeys) { [Environment]::SetEnvironmentVariable($key,$savedEnv[$key]) }
    if ($created) {
        & docker rm -f -v $container | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Warning "Could not remove disposable container $container" }
    }
    Pop-Location
}
