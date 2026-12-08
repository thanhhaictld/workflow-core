#Requires -Version 7.0
[CmdletBinding()]
param([ValidateSet('before-claim','after-claim','during-execution','worker-before-claim','worker-during-execution')][string]$Scenario = 'before-claim',
      [string]$Output = 'scaling/benchmarks/results/push-local/failover',
      [ValidateSet('none','required','preferred')][string]$Affinity = 'none',
      [switch]$Graceful,
      [switch]$BulkNativeActivities)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$root = (Get-Location).Path
$outDir = [IO.Path]::GetFullPath($Output)
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$suffix = [guid]::NewGuid().ToString('N').Substring(0,8)
$db = 'wfc_push_ha_' + $suffix
$proxy = 'wfc-push-ha-' + $suffix
$run = 'ha-' + $Scenario + $(if ($Affinity -ne 'none') { '-' + $Affinity }) + '-' + $suffix
$token = 'push-failover-local-token-20261114'
$headers = @{ Authorization = "Bearer $token" }
if ($Graceful -and -not $IsLinux) { throw 'Graceful fault injection requires Linux SIGTERM' }
if ($Affinity -eq 'preferred' -and $Scenario -ne 'worker-during-execution') {
    throw 'Preferred fallback scenario requires a worker fault during execution'
}
$primaryKey = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$fallbackKey = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
function Get-KeyDigest([string]$Key) {
    [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($Key)))
}
$pools = @{}
$pools[(Get-KeyDigest $primaryKey)] = @{ region='eastus'; nodeId='node-01'; labels=@{ network='private' } }
$pools[(Get-KeyDigest $fallbackKey)] = @{ region='westus'; nodeId='node-02'; labels=@{ network='private' } }
$poolConfig = $pools | ConvertTo-Json -Depth 5 -Compress
$hubDll = Join-Path $root 'scaling/src/WorkflowCore.Hub.Server/bin/Release/net10.0/WorkflowCore.Hub.Server.dll'
$workerDll = Join-Path $root 'scaling/sample/onboarding/WorkflowCore.Provisioner.Host/bin/Release/net10.0/WorkflowCore.Provisioner.Host.dll'
$dotnet = (Get-Command dotnet).Source
$backgroundWindow = if ($IsWindows) { @{ WindowStyle = 'Hidden' } } else { @{} }
$pgContainer = if ($env:WFC_PUSH_FAILOVER_POSTGRES_CONTAINER) { $env:WFC_PUSH_FAILOVER_POSTGRES_CONTAINER } else { 'workflow-core-monitor-postgres-1' }
$pgPort = if ($env:WFC_PUSH_FAILOVER_PGPORT) { [int]$env:WFC_PUSH_FAILOVER_PGPORT } else { 55432 }
$template = Join-Path $root 'scaling/benchmarks/hub-push-failover-nginx.conf'
# Select free ephemeral host ports; previous fixed 54110 collided on a CI runner.
function Test-FreePort([int]$Port) {
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $Port)
    try { $listener.Start(); return $true }
    catch [System.Net.Sockets.SocketException] { return $false }
    finally { $listener.Stop() }
}
$hubAPort = 0
for ($attempt = 0; $attempt -lt 40; $attempt++) {
    $candidate = Get-Random -Minimum 20000 -Maximum 50000
    if ((Test-FreePort $candidate) -and (Test-FreePort ($candidate+1)) -and (Test-FreePort ($candidate+2))) {
        $hubAPort = $candidate
        break
    }
}
if ($hubAPort -eq 0) { throw 'No available three-port range for failover test' }
$hubBPort = $hubAPort + 1
$proxyPort = $hubAPort + 2
$config = Join-Path $outDir "$run-nginx.conf"
(Get-Content $template -Raw).Replace('54110',"$hubAPort").Replace('54111',"$hubBPort") |
    Set-Content -Encoding utf8 $config
Write-Host "Failover test ports: Hub A=$hubAPort, Hub B=$hubBPort, nginx=$proxyPort"
$conn = "Host=127.0.0.1;Port=$pgPort;Database=$db;Username=workflow;Password=workflow_dev_only"
$execLog = Join-Path $outDir "$run-execution.jsonl"
$sideLog = Join-Path $outDir "$run-effects.jsonl"
$hubA = $null; $hubB = $null; $worker = $null
$workerFault = $Scenario.StartsWith('worker-')
$beforeClaim = $Scenario -in @('before-claim','worker-before-claim')
$result = [ordered]@{ scenario=$Scenario; affinity=$Affinity; graceful=[bool]$Graceful; bulkNativeActivities=[bool]$BulkNativeActivities; database=$db; runId=$run; started=[DateTime]::UtcNow.ToString('O'); events=@(); errors=@() }
function Mark([string]$Name) { $result.events += @{ name=$Name; at=[DateTime]::UtcNow.ToString('O') } }
function Query([string]$Sql) {
    $value = & docker exec $pgContainer psql -U workflow -d $db -A -t -v ON_ERROR_STOP=1 -c $Sql
    if ($LASTEXITCODE -ne 0) { throw "psql failed: $Sql" }
    return ($value -join "`n").Trim()
}
function Wait-Until([scriptblock]$Condition, [int]$Seconds, [string]$Label) {
    $deadline = [DateTime]::UtcNow.AddSeconds($Seconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        try { if (& $Condition) { return } } catch { }
        Start-Sleep -Milliseconds 300
    }
    throw "Timed out waiting for $Label after $Seconds seconds"
}
function Stop-FaultedProcess([System.Diagnostics.Process]$Process, [string]$Role) {
    if ($Graceful) {
        Mark "$Role-sigterm"
        & /bin/kill -TERM $Process.Id
        if ($LASTEXITCODE -ne 0) { throw "Could not signal $Role" }
        if (-not $Process.WaitForExit(40000)) { throw "$Role did not exit after SIGTERM" }
        if ($Process.ExitCode -ne 0) { throw "$Role graceful exit code $($Process.ExitCode)" }
    } else {
        Mark "$Role-hard-killed"
        $Process.Kill()
        if (-not $Process.WaitForExit(10000)) { throw "$Role did not exit after hard kill" }
    }
}
function Start-Hub([int]$Port, [string]$Node, [int]$Delay) {
    $vars = @{
        ASPNETCORE_URLS="http://0.0.0.0:$Port"; WFC_PG=$conn; WFC_HUB_AUTH_TOKEN=$token
        WFC_HUB_MATCHING_ENABLED='true'; WFC_HUB_MATCHING_NODE_ID=$Node
        WFC_HUB_MATCHING_ADVERTISE_URL="http://127.0.0.1:$Port"
        WFC_HUB_MATCHING_PEERS="http://127.0.0.1:$hubAPort,http://127.0.0.1:$hubBPort"
        WFC_HUB_MATCHING_PARTITIONS='1'; WFC_HUB_PUSH_ENABLED='true'; WFC_HUB_DB_POOL='12'
        WFC_HUB_MATCHING_CANDIDATES_ENABLED='true'; WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY='2'
        WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED='false'
        WFC_HUB_CLAIM_ADMISSION_ENABLED='true'; WFC_HUB_CLAIM_ADMISSION_LIMIT='3'
        WFC_HUB_PUSH_TEST_BEFORE_SEND_MS="$Delay"; Logging__LogLevel__Default='Warning'
    }
    if ($Affinity -ne 'none') {
        $vars.WFC_HUB_PROCESSOR_AFFINITY_ENABLED='true'
        $vars.WFC_HUB_EXTENDED_AFFINITY_ENABLED='true'
        $vars.WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS=$poolConfig
        $vars.WFC_HUB_NATIVE_BULK_ACTIVITIES=([bool]$BulkNativeActivities).ToString().ToLowerInvariant()
    }
    Start-Process @backgroundWindow -FilePath $dotnet -ArgumentList @($hubDll) -Environment $vars -PassThru `
        -RedirectStandardOutput (Join-Path $outDir "$run-$Node.stdout.log") `
        -RedirectStandardError (Join-Path $outDir "$run-$Node.stderr.log")
}
try {
    & docker exec $pgContainer createdb -U workflow $db
    if ($LASTEXITCODE -ne 0) { throw 'Could not create isolated test database' }
    & docker exec $pgContainer sh -c "pg_dump -U workflow --schema-only --schema=wfc_scale workflow | psql -q -v ON_ERROR_STOP=1 -U workflow -d $db"
    if ($LASTEXITCODE -ne 0) { throw 'Could not copy runtime schema' }
    # Docker Engine on Linux needs an explicit host-gateway alias. Docker
    # Desktop already supplies host.docker.internal.
    $hostAlias = if ($IsLinux) { @('--add-host', 'host.docker.internal:host-gateway') } else { @() }
    & docker run -d --name $proxy @hostAlias -p "127.0.0.1:${proxyPort}:5100" -v "${config}:/etc/nginx/conf.d/default.conf:ro" nginx:1.29-alpine | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not start isolated nginx proxy' }
    $delay = if ($Scenario -eq 'after-claim') { 20000 } else { 0 }
    $hubA = Start-Hub $hubAPort 'hub-a' $delay
    Wait-Until { (Invoke-RestMethod "http://127.0.0.1:$hubAPort/health/ready" -TimeoutSec 2).status -eq 'ready' } 30 'Hub A ready'
    # Each worker process gets a different scratch filesystem, like a new
    # Kubernetes pod on another node with no mounted worker data.
    $firstScratch = Join-Path $outDir "$run-first-pod"
    $replacementScratch = Join-Path $outDir "$run-replacement-pod"
    New-Item -ItemType Directory -Force -Path $firstScratch,$replacementScratch | Out-Null
    $result.workerScratch = @($firstScratch,$replacementScratch)
    $workerVars = @{
        WFC_HUB_URL="http://127.0.0.1:$proxyPort"; WFC_HUB_AUTH_TOKEN=$token; WFC_HUB_PUSH_ENABLED='true'
        WFC_HUB_PUSH_TRUSTED_OWNERS="http://127.0.0.1:$hubAPort,http://127.0.0.1:$hubBPort"
        WFC_HUB_MATCHING_PARTITIONS='1'; WFC_HUB_WORKER_HUB='onboarding'
        TMPDIR=$firstScratch
        WORKFLOW_WORKERS='4'; ACTIVITY_WORKERS='4'; WFC_SAMPLE_PROVISION_DELAY_MS='15000'
        WFC_HUB_EXECUTION_OBSERVATION_LOG=$execLog; WFC_HUB_SIDE_EFFECT_OBSERVATION_LOG=$sideLog
        Logging__LogLevel__Default='Warning'
    }
    if ($Affinity -ne 'none') {
        $workerVars.WFC_SAMPLE_FAILOVER_AFFINITY=$Affinity
        $workerVars.WFC_PROCESSOR_REGION='eastus'
        $workerVars.WFC_PROCESSOR_NODE_ID='node-01'
        $workerVars.WFC_PROCESSOR_LABELS='{"network":"private"}'
        $workerVars.WFC_PROCESSOR_TOPOLOGY_KEY=$primaryKey
        # The old lease must be captured while the pinned activity is executing.
        $workerVars.WFC_SAMPLE_PROVISION_DELAY_MS='20000'
    }
    $worker = Start-Process @backgroundWindow -FilePath $dotnet -ArgumentList @($workerDll) -Environment $workerVars -PassThru `
        -RedirectStandardOutput (Join-Path $outDir "$run-worker.stdout.log") `
        -RedirectStandardError (Join-Path $outDir "$run-worker.stderr.log")
    Wait-Until { (Invoke-RestMethod "http://127.0.0.1:$hubAPort/api/hub/workers/transport-diagnostics" -Headers $headers -TimeoutSec 2).pushConnected -eq 1 } 45 'one active push session on A'
    $diagA = Invoke-RestMethod "http://127.0.0.1:$hubAPort/api/hub/workers/transport-diagnostics" -Headers $headers -TimeoutSec 2
    if (-not $diagA.candidateEnabled) { throw 'Candidate-mode matching was not active on Hub A' }
    $result.initialMatching = $diagA
    $hubB = Start-Hub $hubBPort 'hub-b' 0
    Wait-Until { (Invoke-RestMethod "http://127.0.0.1:$hubBPort/health/ready" -TimeoutSec 2).status -eq 'ready' } 30 'Hub B ready'
    Mark 'both-hubs-and-sessions-ready'
    $oldLease = $null
    if (-not $beforeClaim) {
        for ($i=0; $i -lt 2; $i++) {
            $body = @{ hubId='onboarding'; definitionId='tenant-onboarding'; version=5; runId=$run
                idempotencyKey="${run}:$i"; input=@{ tenantId="same-$suffix"; organizationName="Failover $i" } } | ConvertTo-Json -Depth 5
            Invoke-RestMethod "http://127.0.0.1:$proxyPort/api/hub/workflows" -Headers $headers -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 10 | Out-Null
        }
        if ($Scenario -eq 'after-claim') {
            Wait-Until { [int](Query "SELECT count(*) FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='$run' AND t.state=1") -gt 0 } 30 'committed claim before delayed SSE send'
        } else {
            Wait-Until { (Test-Path $execLog) -and ((Get-Content $execLog -Raw) -match '"taskType":"provision-tenant"') } 45 'active provision execution'
        }
        $activeType = if ($Scenario -eq 'worker-during-execution' -or ($Affinity -ne 'none' -and $Scenario -eq 'during-execution')) { "AND t.task_type='provision-tenant'" } else { '' }
        if ($Affinity -ne 'none') {
            # Select the exact already-started lease rather than another task
            # that happens to be durably granted but is still waiting for SSE.
            $observed = Get-Content $execLog | ForEach-Object { $_ | ConvertFrom-Json } |
                Where-Object { $_.taskType -eq 'provision-tenant' } | Select-Object -First 1
            $observedId = [guid]$observed.taskId
            $observedEpoch = [long]$observed.epoch
            $activeType += " AND t.id='$observedId' AND t.epoch=$observedEpoch"
        }
        $oldLease = Query "SELECT json_build_object('id',t.id,'owner',t.owner,'epoch',t.epoch) FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='$run' AND t.state=1 $activeType ORDER BY t.sequence LIMIT 1" | ConvertFrom-Json
        if ($null -eq $oldLease) { throw 'Expected a live task lease before fault injection' }
        $result.oldTaskLease = $oldLease
        if ($Affinity -ne 'none') {
            $pinnedStarts = @(Get-Content $execLog | ForEach-Object { $_ | ConvertFrom-Json } |
                Where-Object { $_.taskType -eq 'provision-tenant' })
            if (-not ($pinnedStarts | Where-Object { $_.taskId -eq $oldLease.id -and $_.epoch -eq $oldLease.epoch })) {
                throw 'The captured pinned lease was not observed executing before fault injection'
            }
            $result.initialPlacement = Query "SELECT json_build_object('region',affinity_policy_lease_region,'node',affinity_policy_lease_node_id,'epoch',affinity_policy_lease_epoch,'fallbackAt',affinity_fallback_at) FROM wfc_scale.hub_task WHERE id='$($oldLease.id)'" | ConvertFrom-Json
            if ($result.initialPlacement.region -ne 'eastus' -or $result.initialPlacement.node -ne 'node-01' -or
                $result.initialPlacement.epoch -ne $oldLease.epoch) { throw 'Initial pinned execution had no matching durable proof' }
        }
    }
    $owner = Query "SELECT split_part(owner_id, ':', 1) FROM wfc_scale.hub_matching_partition_owner WHERE hub_id='onboarding' AND matching_partition=0"
    if ($owner -ne 'hub-a') { throw "Unexpected initial matching owner: $owner" }
    $killTime = [DateTime]::UtcNow
    if ($workerFault) {
        Stop-FaultedProcess $worker 'worker'
        # A new incarnation gets a fresh scratch filesystem, no journal or
        # mounted state. PostgreSQL leases and Hub session cleanup recover work.
        $workerVars.TMPDIR = $replacementScratch
        if ($Affinity -eq 'preferred') {
            $workerVars.WFC_PROCESSOR_REGION='westus'
            $workerVars.WFC_PROCESSOR_NODE_ID='node-02'
            $workerVars.WFC_PROCESSOR_TOPOLOGY_KEY=$fallbackKey
        }
        $worker = Start-Process @backgroundWindow -FilePath $dotnet -ArgumentList @($workerDll) -Environment $workerVars -PassThru `
            -RedirectStandardOutput (Join-Path $outDir "$run-worker-restarted.stdout.log") `
            -RedirectStandardError (Join-Path $outDir "$run-worker-restarted.stderr.log")
        Wait-Until {
            -not $worker.HasExited -and
            (Invoke-RestMethod "http://127.0.0.1:$hubAPort/api/hub/workers/transport-diagnostics" -Headers $headers -TimeoutSec 2).pushConnected -ge 1
        } 90 'replacement worker SSE session on the surviving Hub'
        Mark 'worker-restarted'
        $result.workerToReconnectSeconds = [Math]::Round(([DateTime]::UtcNow - $killTime).TotalSeconds, 2)
    } else {
        Stop-FaultedProcess $hubA 'owner'
        Wait-Until { (Query "SELECT split_part(owner_id, ':', 1) FROM wfc_scale.hub_matching_partition_owner WHERE hub_id='onboarding' AND matching_partition=0") -eq 'hub-b' } 120 'Hub B ownership takeover'
        Mark 'owner-takeover'
        $result.ownerTakeoverSeconds = [Math]::Round(([DateTime]::UtcNow - $killTime).TotalSeconds, 2)
        Wait-Until { (Invoke-RestMethod "http://127.0.0.1:$hubBPort/api/hub/workers/transport-diagnostics" -Headers $headers -TimeoutSec 2).pushConnected -eq 1 } 60 'worker session reconnected to Hub B'
        Mark 'sessions-reconnected'
        $result.ownerToReconnectSeconds = [Math]::Round(([DateTime]::UtcNow - $killTime).TotalSeconds, 2)
        if ($result.ownerToReconnectSeconds -ge 65) { throw 'SSE reconnection exceeded the failover latency budget' }
    }
    $survivorPort = if ($workerFault) { $hubAPort } else { $hubBPort }
    $diagUrl = "http://127.0.0.1:$survivorPort/api/hub/workers/transport-diagnostics"
    $diagRecovered = Invoke-RestMethod $diagUrl -Headers $headers -TimeoutSec 2
    if (-not $diagRecovered.candidateEnabled) { throw 'Candidate matching was not active after fault recovery' }
    $result.recoveredMatching = $diagRecovered
    if ($beforeClaim) {
        for ($i=0; $i -lt 2; $i++) {
            $body = @{ hubId='onboarding'; definitionId='tenant-onboarding'; version=5; runId=$run
                idempotencyKey="${run}:$i"; input=@{ tenantId="same-$suffix"; organizationName="Failover $i" } } | ConvertTo-Json -Depth 5
            Invoke-RestMethod "http://127.0.0.1:$proxyPort/api/hub/workflows" -Headers $headers -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 15 | Out-Null
        }
    }
    Wait-Until { [int](Query "SELECT count(*) FROM wfc_scale.hub_workflow WHERE run_id='$run' AND completed_at IS NOT NULL") -eq 2 } 180 'both workflows complete'
    Mark 'workflows-completed'
    # A hard-killed worker may leave ambiguous, durably granted leases.
    # Keep their credits fenced through the 45s lease TTL and one recovery sweep
    # rather than assuming every old slot can be retired within 20 seconds.
    $creditSettleBudget = if ($workerFault) { 90 } else { 20 }
    $creditSettleStarted = [DateTime]::UtcNow
    Wait-Until {
        $d = Invoke-RestMethod $diagUrl -Headers $headers -TimeoutSec 2
        # Preserve the last observation even when the cleanup assertion times out,
        # so leaked credit, pending admission, and stale SSE session are distinguishable.
        $result.postCompletionDiagnostics = $d
        # One stream carries the two independently configured four-slot budgets.
        $d.pushConnected -eq 1 -and
            $d.candidateCredits -ge 0 -and
            $d.candidateCredits -le 8 -and
            $d.candidateReservations -eq 0 -and
            $d.candidateUncertain -eq 0 -and
            $d.candidateAdmissionsActive -eq 0
    } $creditSettleBudget 'bounded waiting credits and no leaked reservations, uncertain leases or admissions after completion'
    $result.creditSettleSeconds = [Math]::Round(([DateTime]::UtcNow - $creditSettleStarted).TotalSeconds, 2)
    $result.finalMatching = Invoke-RestMethod $diagUrl -Headers $headers -TimeoutSec 2
    $result.taskSummary = Query "SELECT json_build_object('tasks',count(*),'complete',count(*) FILTER (WHERE t.state=2),'retries',sum(greatest(t.attempts-1,0))) FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='$run'" | ConvertFrom-Json
    $result.fifoOverlaps = [int](Query "SELECT count(*) FROM wfc_scale.hub_task_attempt a JOIN wfc_scale.hub_task ta ON ta.id=a.task_id JOIN wfc_scale.hub_workflow wa ON wa.id=ta.workflow_id JOIN wfc_scale.hub_task_attempt b ON b.task_id<>a.task_id AND a.claimed_at < coalesce(b.finished_at,now()) AND b.claimed_at < coalesce(a.finished_at,now()) JOIN wfc_scale.hub_task tb ON tb.id=b.task_id JOIN wfc_scale.hub_workflow wb ON wb.id=tb.workflow_id WHERE wa.run_id='$run' AND wb.run_id='$run' AND ta.task_type='provision-tenant' AND tb.task_type='provision-tenant'")
    # New onboarding v5 intentionally has no business-key FIFO policy.
    # Cross-workflow provisioning overlap is allowed and recorded for diagnosis.
    if ($result.taskSummary.tasks -ne $result.taskSummary.complete) { throw 'Incomplete tasks after failover' }
    if ($Affinity -ne 'none') {
        $result.placementSummary = Query "SELECT json_build_object('pinned',count(*),'invalid',count(*) FILTER (WHERE t.affinity_policy_lease_epoch IS DISTINCT FROM t.epoch OR t.affinity_policy_lease_labels IS NULL OR NOT (t.affinity_policy_lease_labels @> t.required_labels) OR t.required_labels IS DISTINCT FROM '{`"network`":`"private`"}'::jsonb OR (t.preferred_region IS NOT NULL AND (t.affinity_policy_lease_region,t.affinity_policy_lease_node_id) IS DISTINCT FROM (t.preferred_region,t.preferred_node_id) AND (t.affinity_policy_lease_at IS NULL OR t.affinity_policy_lease_at<t.affinity_fallback_at)) OR (t.required_region IS NOT NULL AND (t.affinity_lease_region,t.affinity_lease_node_id) IS DISTINCT FROM (t.required_region,t.required_node_id))), 'required',count(*) FILTER (WHERE t.required_region='eastus' AND t.required_node_id='node-01'), 'preferred',count(*) FILTER (WHERE t.preferred_region='eastus' AND t.preferred_node_id='node-01' AND t.affinity_fallback_seconds=30 AND t.affinity_fallback_at IS NOT NULL), 'fallback',count(*) FILTER (WHERE t.affinity_policy_lease_region='westus' AND t.affinity_policy_lease_node_id='node-02')) FROM wfc_scale.hub_task t JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id WHERE w.run_id='$run' AND t.task_type='provision-tenant'" | ConvertFrom-Json
        if ($result.placementSummary.pinned -ne 2 -or $result.placementSummary.invalid -ne 0) { throw 'Invalid or missing durable placement evidence' }
        if ($Affinity -eq 'required' -and ($result.placementSummary.required -ne 2 -or $result.placementSummary.fallback -ne 0)) { throw 'Required node affinity was relaxed' }
        if ($Affinity -eq 'preferred') {
            if ($result.placementSummary.preferred -ne 2 -or $result.placementSummary.fallback -lt 1) { throw 'Expected real preferred-node fallback' }
            $result.finalPlacement = Query "SELECT json_build_object('region',affinity_policy_lease_region,'node',affinity_policy_lease_node_id,'epoch',epoch,'fallbackAt',affinity_fallback_at) FROM wfc_scale.hub_task WHERE id='$($oldLease.id)'" | ConvertFrom-Json
            if ($result.finalPlacement.fallbackAt -ne $result.initialPlacement.fallbackAt -or $result.finalPlacement.epoch -le $oldLease.epoch -or $result.finalPlacement.region -ne 'westus') { throw 'Recovered task reset fallback deadline or did not acquire a new epoch on fallback processor' }
        }
        if ($workerFault -and -not $Graceful -and $result.taskSummary.retries -lt 1) { throw 'Expected a durable retry after abrupt pinned-worker loss' }
    }
    $starts = @(Get-Content $execLog | ForEach-Object { $_ | ConvertFrom-Json })
    $effects = @(Get-Content $sideLog | ForEach-Object { $_ | ConvertFrom-Json })
    $result.executionStarts = $starts.Count
    $result.duplicateSameEpochStarts = [int]($starts | Group-Object { "$($_.taskId):$($_.epoch)" } | Where-Object Count -gt 1 | ForEach-Object { $_.Count - 1 } | Measure-Object -Sum).Sum
    $result.sideEffects = $effects.Count
    $result.missingDispatchKeys = @($effects | Where-Object { -not $_.dispatchKey }).Count
    $result.duplicateSideEffects = [int]($effects | Group-Object { "$($_.workflowId):$($_.dispatchKey)" } | Where-Object Count -gt 1 | ForEach-Object { $_.Count - 1 } | Measure-Object -Sum).Sum
    if ($result.duplicateSameEpochStarts -or $result.missingDispatchKeys -or $result.duplicateSideEffects -or $result.sideEffects -ne 6) { throw 'Unexpected execution or side-effect observation' }
    # Catch accidental reintroduction of the worker-side credit journal.
    $workerJournals = @(Get-ChildItem -Path $firstScratch,$replacementScratch -Filter 'wfc-hub-push-*.json' -Recurse -File -ErrorAction SilentlyContinue)
    if ($workerJournals.Count -gt 0) { throw 'Stateless worker unexpectedly wrote a credit journal' }
    if ($null -ne $oldLease) {
        try {
            $hb = @{ workerId=$oldLease.owner; epoch=$oldLease.epoch } | ConvertTo-Json
            Invoke-WebRequest "http://127.0.0.1:$survivorPort/api/hub/tasks/$($oldLease.id)/heartbeat" -Headers $headers -Method Post -ContentType 'application/json' -Body $hb -TimeoutSec 10 | Out-Null
            throw 'Stale heartbeat unexpectedly accepted'
        } catch [Microsoft.PowerShell.Commands.HttpResponseException] {
            $result.staleHeartbeatStatus = [int]$_.Exception.Response.StatusCode
            if ($result.staleHeartbeatStatus -ne 409) { throw }
        }
    }
    if ($Affinity -ne 'none') {
        $result.affinityDiagnostics = Invoke-RestMethod "http://127.0.0.1:$survivorPort/api/hub/workers/affinity-diagnostics" -Headers $headers -TimeoutSec 10
        if ($result.affinityDiagnostics.scope -ne 'hub-process' -or $result.affinityDiagnostics.sessions.verified -lt 1) {
            throw 'Missing live verified topology session diagnostics'
        }
        if ($Affinity -eq 'preferred' -and $result.affinityDiagnostics.counters.fallbackAdmissions -lt 1) {
            throw 'Confirmed fallback admission was not observed by affinity telemetry'
        }
    }
    $result.outcome='passed'
} catch {
    $result.outcome='failed'; $result.errors += $_.ToString()
} finally {
    $result.finished=[DateTime]::UtcNow.ToString('O')
    $result | ConvertTo-Json -Depth 10 | Set-Content -Encoding utf8 (Join-Path $outDir "$run-result.json")
    foreach ($proc in @($worker,$hubA,$hubB)) { if ($null -ne $proc -and -not $proc.HasExited) { Stop-Process -Id $proc.Id -Force } }
    & docker rm -f $proxy 2>$null | Out-Null
    Write-Host ($result | ConvertTo-Json -Compress -Depth 10)
}
if ($result.outcome -ne 'passed') { exit 1 }
