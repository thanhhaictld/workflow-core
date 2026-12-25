[CmdletBinding()]
param(
    [ValidateSet('up','down','ps','logs','clean','test')][string]$Action='up',
    [ValidatePattern('^wfc-fast-path(?:-[a-z0-9-]+)?$')][string]$Project='wfc-fast-path',
    [ValidateRange(32,16000)][int]$Count=1000,
    [ValidateRange(1,64)][int]$Concurrency=16,
    [ValidateRange(1,20)][int]$Repeat=1,
    [ValidatePattern('^[A-Za-z0-9_.-]{1,64}$')][string]$Scenario='default',
    [string]$Results='artifacts/native-direct-continuation',
    [int]$GrafanaPort=13001,[int]$PrometheusPort=19090,[int]$OtlpPort=14318,[int]$TempoPort=13200
)
$ErrorActionPreference='Stop'
$root=(Resolve-Path (Join-Path $PSScriptRoot '..')).Path
# All services local only, independent of golden .env credentials/ports.
$env:WFC_OBSERVABILITY_PROJECT=$Project
$env:PG_USER='workflow'
$env:PG_PASSWORD='workflow_dev_only'
$env:PG_DATABASE='workflow'
$env:WFC_HUB_AUTH_TOKEN='unused-fast-path-lab'
$env:GRAFANA_USER='admin'
$env:GRAFANA_PASSWORD='local-grafana-change-this'
$env:GRAFANA_PORT="$GrafanaPort"
$env:PROMETHEUS_PORT="$PrometheusPort"
$env:OTLP_HTTP_PORT="$OtlpPort"
$env:TEMPO_PORT="$TempoPort"
$compose=@('compose','-p',$Project,'--env-file',(Join-Path $root 'scaling/observability/fast-path.env'),'-f',(Join-Path $root 'scaling/observability/compose.fast-path.yaml'))
function Dc {
    & docker @compose @args
    if ($LASTEXITCODE -ne 0) { throw "Compose failed: $args" }
}
Push-Location $root
try {
switch ($Action) {
    'up' {
        Dc up -d postgres
        Dc run --rm migrate
        $sql=Get-Content -Raw -LiteralPath (Join-Path $root 'scaling/observability/fast-path-results.sql')
        $sql | & docker @compose exec -T postgres psql -U workflow -d workflow -v ON_ERROR_STOP=1
        if ($LASTEXITCODE -ne 0) { throw 'Result schema initialization failed' }
        Dc up -d otel-collector prometheus postgres-process-exporter tempo loki grafana
        Write-Host "Grafana: http://localhost:$GrafanaPort/d/workflow-fast-path"
    }
    'down' { Dc down }
    'ps' { Dc ps -a }
    'logs' { Dc logs --tail 100 }
    'clean' { Dc down -v }
    'test' {
        $container=(& docker @compose ps -q postgres | Out-String).Trim()
        if ($LASTEXITCODE -ne 0 -or -not $container) { throw 'Run make fast-path-ups first' }
        $mapping=(& docker port $container '5432/tcp' | Out-String).Trim()
        if ($LASTEXITCODE -ne 0 -or $mapping -notmatch '^127\.0\.0\.1:(\d+)$') { throw "Invalid PostgreSQL mapping: $mapping" }
        $port=[int]$Matches[1]
        $env:WFC_TEST_PG="Host=127.0.0.1;Port=$port;Database=workflow;Username=workflow;Password=workflow_dev_only"
        $env:BENCH_POSTGRES_CONTAINER=$container
        $env:BENCH_COUNT="$Count"
        $env:BENCH_CONCURRENCY="$Concurrency"
        $env:BENCH_SCENARIO=$Scenario
        $env:BENCH_OBSERVABILITY_ENDPOINT="http://127.0.0.1:$OtlpPort"
        if (-not [IO.Path]::IsPathRooted($Results)) { $Results=Join-Path $root $Results }
        $csproj=Join-Path $root 'scaling/benchmarks/native-direct-continuation/NativeDirectContinuation.csproj'
        & dotnet build $csproj -c Release --nologo
        if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
        for ($iteration=1;$iteration -le $Repeat;$iteration++) {
            $id=(Get-Date -Format 'yyyyMMdd-HHmmss')+'-'+[Guid]::NewGuid().ToString('N').Substring(0,8)
            $env:BENCH_RUN_ID=$id
            $out=Join-Path $Results $id
            New-Item -ItemType Directory -Path $out -Force | Out-Null
            $env:BENCH_REPORT=Join-Path $out 'direct-continuation.json'
            Write-Host "Scenario $Scenario, repeat $iteration/$Repeat, run $id"
            & dotnet run --no-build -c Release --project $csproj 2>&1 | Tee-Object -FilePath (Join-Path $out 'benchmark.log')
            if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: $out" }
            $r=Get-Content -Raw -LiteralPath $env:BENCH_REPORT | ConvertFrom-Json
            $rows=@($r.results)
            if ($rows.Count -ne 4 -or ($rows.mode -join ',') -ne 'control,direct,direct,control') { throw 'Unexpected ABBA result' }
            foreach ($row in $rows) {
                if ($row.completed -ne $Count -or @($row.verified).Count -ne 7 -or @($row.verified | Where-Object { $_ -ne $Count }).Count -ne 0 -or ($row.mode -eq 'direct' -and ($row.granted -ne $Count -or $row.fallback -ne 0))) { throw 'Durability verification failed' }
            }
            $a=@($rows | Where-Object mode -eq 'control'); $b=@($rows | Where-Object mode -eq 'direct')
            $lines=@('# Fast path A/B','',"Scenario: $Scenario, run: $id, $Count workflows/arm, $Concurrency callers",'','| Metric | Control | Direct | Change |','|---|---:|---:|---:|')
            $culture=[Globalization.CultureInfo]::InvariantCulture
            foreach ($m in @('throughputPerSecond','p50Ms','p95Ms','p99Ms','pgCpuMsPerWorkflow','walBytesPerWorkflow','pgTransactionsPerWorkflow','pgBlockHitsPerWorkflow')) {
                $x=[double](($a | Measure-Object -Property $m -Average).Average);$y=[double](($b | Measure-Object -Property $m -Average).Average)
                $change=if($x -ne 0){(($y/$x-1)*100).ToString('+0.0;-0.0;0.0',$culture)+'%'}else{'n/a'}
                $lines+=('| {0} | {1} | {2} | {3} |' -f $m,$x.ToString('F3',$culture),$y.ToString('F3',$culture),$change)
            }
            $lines | Set-Content -LiteralPath (Join-Path $out 'summary.md') -Encoding utf8
            $lines | Write-Output
        }
    }
}
} finally { Pop-Location }
