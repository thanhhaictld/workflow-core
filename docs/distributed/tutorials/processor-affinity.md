# Run a processor affinity failover lab

Run two onboarding workflows, stop the processor during `provision-tenant`, and compare where the activity resumes. With **required** placement the replacement must serve the same region and node. With **preferred** placement a worker in another region can take over after the durable fallback deadline, if it still satisfies the required label.

!!! important "Master branch / REST and SSE"
    Run this lab on `master` with the multiplexed SSE runtime. The [golden gRPC tutorials](../learning-path.md) use a separate runtime branch.

## 1. Prepare an isolated database

You need the .NET 10 SDK, PowerShell 7.4 or later, and a local Docker engine running Linux containers. Open PowerShell at the repository root on `master` and run the lab commands in the same shell.

```powershell
dotnet build scaling/WorkflowCore.Scaling.slnx -c Release
```

Start a dedicated PostgreSQL 17 container bound to loopback. The failover harness uses the development database credentials below and clones the migrated `wfc_scale` schema into a separate database for each run. If port `55433` is busy, set `$labPort` to a free port before starting the container.

```powershell
$labDb = 'wfc-processor-affinity-lab'
$labPort = 55433
$migrations = (Resolve-Path scaling/sql).Path

docker run --rm -d --name $labDb -p "127.0.0.1:${labPort}:5432" `
    -e POSTGRES_DB=workflow -e POSTGRES_USER=workflow `
    -e POSTGRES_PASSWORD=workflow_dev_only `
    --mount "type=bind,source=$migrations,target=/migrations,readonly" postgres:17
if ($LASTEXITCODE -ne 0) { throw 'Could not start lab PostgreSQL' }

$deadline = [DateTime]::UtcNow.AddSeconds(60)
do {
    docker exec $labDb pg_isready -h 127.0.0.1 -U workflow -d workflow | Out-Null
    if ($LASTEXITCODE -eq 0) { break }
    if ([DateTime]::UtcNow -ge $deadline) { throw 'Lab PostgreSQL was not ready after 60 seconds' }
    Start-Sleep -Seconds 1
} while ($true)

Get-ChildItem scaling/sql -Filter '*.sql' -File |
    Where-Object Name -Match '^[0-9]{3}_' |
    Where-Object Name -NotMatch '^(023|025|026|027)_' |
    Sort-Object Name |
    ForEach-Object {
        docker exec $labDb psql -q -U workflow -d workflow -v ON_ERROR_STOP=1 -f "/migrations/$($_.Name)"
        if ($LASTEXITCODE -ne 0) { throw "Migration failed for $($_.Name)" }
    }

$env:WFC_PUSH_FAILOVER_POSTGRES_CONTAINER = $labDb
$env:WFC_PUSH_FAILOVER_PGPORT = "$labPort"
```

This applies migrations `041`–`043`, which add placement metadata and lease proof. The migration selection matches the [affinity failover CI workflow](https://github.com/thanhhaictld/workflow-core/blob/master/.github/workflows/workflow-hub-processor-affinity-failover.yml).

## 2. Recover an activity with required placement

```powershell
$harness = './scaling/benchmarks/hub-push-failover.ps1'
pwsh -NoProfile -File $harness -Scenario worker-during-execution -Affinity required -BulkNativeActivities
```

The harness starts two Hubs, a proxy, and a Provisioner. It generates topology credentials, enables both affinity submission flags, and submits two onboarding v5 workflows. Both `provision-tenant` activities require `eastus/node-01` and `network=private`. After one begins executing, the harness kills the Provisioner and starts a new process with the same verified topology. The abandoned lease must expire before that activity can be retried.

The report should show `outcome: passed`, `placementSummary.required: 2`, `placementSummary.invalid: 0`, and `placementSummary.fallback: 0`. The worker process changed, and the required placement stayed the same. If the required topology is unavailable, the activity waits for a matching processor.

## 3. Recover the same activity type with preferred placement

```powershell
pwsh -NoProfile -File $harness -Scenario worker-during-execution -Affinity preferred -BulkNativeActivities
```

Here the initial worker is still `eastus/node-01`. The replacement advertises `westus/node-02` with its own topology credential and the same `network=private` label. The persisted fallback deadline is 30 seconds after initial scheduling in this lab. The replacement can claim the interrupted activity once the deadline has passed and the abandoned lease has expired. A worker with `network=public` is ineligible even after the deadline.

## 4. Read the placement evidence

Each run prints a result and saves it with the process logs under `scaling/benchmarks/results/push-local/failover/`. Read the most recent preferred run.

```powershell
$report = Get-ChildItem scaling/benchmarks/results/push-local/failover `
    -Filter '*-preferred-*-result.json' -File |
    Sort-Object LastWriteTime -Descending |
    Select-Object -First 1 |
    Get-Content -Raw |
    ConvertFrom-Json

$report | Select-Object outcome, initialPlacement, finalPlacement, placementSummary, `
    staleHeartbeatStatus, affinityDiagnostics, errors | ConvertTo-Json -Depth 6
```

| Report field | Expected result for preferred placement |
| --- | --- |
| `outcome` | `passed`, with both workflows completed |
| `initialPlacement` and `finalPlacement` | The interrupted task moves from `eastus/node-01` to `westus/node-02` with a higher lease epoch and the same `fallbackAt` |
| `placementSummary` | `preferred` is `2`, `fallback` is at least `1`, and `invalid` is `0`. The harness checks the required labels, lease epoch, and fallback admission time in PostgreSQL |
| `staleHeartbeatStatus` | `409` for the old lease epoch |
| `affinityDiagnostics.counters.fallbackAdmissions` | At least one confirmed fallback admission on the Hub queried by the harness |

If the run fails, start with `errors` and the Hub and Provisioner logs for that run. Topology registration errors point to the credential, region, node, or label configuration. A placement check failure points to the task's persisted proof.

## 5. Apply the policy in your own workflow

In a native activity registration, set `activity.Affinity` using `HubProcessorAffinity` from `WorkflowCore.Hub`. The sample selects its policy through `WFC_SAMPLE_FAILOVER_AFFINITY`. Use the same pattern alongside your activity's input and output mappings. [Onboarding sample registration](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/sample/onboarding/WorkflowCore.Provisioner.Host/Program.cs)

```csharp
// Use inside the AddActivity registration callback.
activity.Affinity = new HubProcessorAffinity(RequiredRegion: "eastus", RequiredNodeId: "node-01")
{
    RequiredLabels = new Dictionary<string, string> { ["network"] = "private" }
};
```

For preferred placement, set `PreferredRegion` and `PreferredNodeId` in the initializer in place of the constructor arguments, add `FallbackAfterSeconds = 30`, and keep `RequiredLabels`. Use the [processor affinity reference](../architecture/processor-affinity.md) to configure credential-bound topology, rollout flags, and placement diagnostics for your processors.

When finished, stop the lab database. Docker removes the lab container and its database data. The reports stay in the output directory.

```powershell
docker stop $labDb
Remove-Item Env:WFC_PUSH_FAILOVER_POSTGRES_CONTAINER, Env:WFC_PUSH_FAILOVER_PGPORT
```
