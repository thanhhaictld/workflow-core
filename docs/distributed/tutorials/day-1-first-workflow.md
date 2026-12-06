# Day 1 — Your first durable workflow on the golden path

The smallest supported golden lab has two Hubs, four matching partitions and four remote processors. This starts the same implementation used by the validated failover suite, including mTLS, two duplex streams, the fast path and Grafana.

!!! important "Run the golden branch"
    The Pages site is published from `master`; the validated runtime and launcher live on `experiment/distributed-connectivity`. Check out that branch before running these commands. The documentation publication does not promote runtime code to master.


## 1. Prerequisites and startup

Install Git, Docker Engine/Desktop with Compose v2, GNU Make, PowerShell 7, Python 3 (available as `python`, or pass `OWNER_PYTHON=python3`) and OpenSSL. A .NET 10 SDK is needed for local code development, not for building inside the supplied Docker images. Run commands from the repository root.

```bash
git clone https://github.com/thanhhaictld/workflow-core.git
cd workflow-core
git fetch origin
git switch experiment/distributed-connectivity
make obs-setup
# Review local database/admin credentials in scaling/observability/.env.
make ups-4
```


The launcher builds images, applies forward migrations, generates disposable lab certificates, starts both Hubs and waits for the policy definitions. Do not run arbitrary historical SQL migrations. The telemetry stack is included.

```bash
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-test-light OBS_PROCESSOR_COUNT=4
```

The light test submits 100 workflows using 10 VUs and audits durable completion. Stop here and investigate if it fails.

## 2. Submit one workflow manually

The golden recovery overlay registers the routed `policy-unordered` v1 and `policy-partition-routed` v1 definitions in namespace `policy-benchmark`. The native-only offboarding and onboarding sample definitions are not registered by the policy-only golden processor. The synthetic activity waits about 75 ms and sets `Completed=true`; it does not contact a real tenant.

Use PowerShell 7 in a separate terminal:

```powershell
$base = 'http://127.0.0.1:5110'
$token = (Get-Content scaling/observability/.env |
  Where-Object { $_ -match '^WFC_HUB_AUTH_TOKEN=' }) -replace '^WFC_HUB_AUTH_TOKEN=', ''
$headers = @{ Authorization = "Bearer $token" }

Invoke-RestMethod "$base/health/ready"
Invoke-RestMethod "$base/api/hub/definitions" -Headers $headers

$run = 'day1-' + [guid]::NewGuid().ToString('N')
$body = @{
  hubId = 'policy-benchmark'
  definitionId = 'policy-unordered'
  version = 1
  runId = $run
  idempotencyKey = "${run}:account-001"
  input = @{ resourceId = 'account-001' }
} | ConvertTo-Json -Depth 10

$created = Invoke-RestMethod "$base/api/hub/workflows" -Method Post -Headers $headers -ContentType 'application/json' -Body $body
$id = $created.workflowId
$created
# Repeat these reads until the workflow reaches Complete.
Invoke-RestMethod "$base/api/hub/workflows/$id" -Headers $headers
Invoke-RestMethod "$base/api/hub/workflows/$id/native-runtime" -Headers $headers
Invoke-RestMethod "$base/api/hub/runs/$run/summary" -Headers $headers
```

HTTP 202 means the start was durably accepted, not that the workflow has finished. Keep the same idempotency key for exact retry of a start request; use a new run ID for a new experiment.

## 3. Follow the fast path

[![Workflow execution waterfall](../../assets/architecture/fast-path-waterfall.png)](../../assets/architecture/fast-path-waterfall.png)

The first workflow turn schedules the routed activity. The matching owner commits its activity lease; the processor executes it. When a workflow slot is reserved and eligibility checks succeed, completion can atomically lease the next workflow turn and return it in the ACK. Otherwise normal matching resumes.

Open [Grafana](http://localhost:3001) and the [workflow monitor](http://localhost:3002). Check the active gRPC lanes, direct continuation outcomes and workflow history. The worker ingress is not a management API: use port 5110 for the start/status example.

## 4. Author your own workflow

Use the actual [policy workflow](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/sample/offboarding/WorkflowCore.Offboarding.Processor/PolicyBenchmarkWorkflows.cs) and [processor host](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/sample/offboarding/WorkflowCore.Offboarding.Processor/Program.cs) as templates. Register the C# definition and routed activity using `AddHubWorkflowRuntime`, keep definition/activity versions consistent, and publish compatible capabilities. The processor needs the worker endpoint and certificate, not PostgreSQL.

For example, the sample fluent definition:

```csharp
public sealed class PolicyUnorderedWorkflow : IWorkflow<PolicyBenchmarkData>
{
    public string Id => "policy-unordered";
    public int Version => 1;
    public void Build(IWorkflowBuilder<PolicyBenchmarkData> builder) => builder
        .StartWith<PolicyUnorderedStep>()
        .Input(s => s.ResourceId, d => d.ResourceId)
        .Output(d => d.Completed, s => s.Completed);
}
```

This excerpt uses the existing sample types; it is not a standalone project scaffold. See the [native authoring contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md).

## Checkpoint and cleanup

- A workflow ID was returned, the workflow completed, and the persisted snapshot/history remained accessible.
- The 100-workflow audit passed, and both gRPC lanes and direct continuation are visible.
- No processor has a PostgreSQL connection string.

Keep the stack running for [Day 2](day-2-multi-hub.md), or stop it without deleting data:

```bash
make obs-down OBS_PROCESSOR_COUNT=4
# Destructive, only for a disposable lab:
# make obs-clean OBS_PROCESSOR_COUNT=4
```
