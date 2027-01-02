# Day 1 — Your first durable workflow on the golden path

The smallest supported golden lab has two Hubs, four matching partitions and four remote processors. This starts the same implementation used by the validated failover suite, including mTLS, two duplex streams, the fast path and Grafana.

!!! important "Development lab"
    The source checkout contains the development launcher. For the versioned preview images, see the [preview Compose bundle](../../../deploy/preview/README.md).


## 1. Prerequisites and startup

Install Git, Docker Engine/Desktop with Compose v2, GNU Make, PowerShell 7, Python 3 (available as `python`, or pass `OWNER_PYTHON=python3`) and OpenSSL. A .NET 10 SDK is needed for local code development, not for building inside the supplied Docker images. Run commands from the repository root.

```bash
git clone --branch master --single-branch https://github.com/thanhhaictld/outpost-oss.git
cd outpost-oss
make obs-setup
# Review local database/admin credentials in deploy/observability/.env.
make ups-4
```


The launcher builds images, applies forward migrations, generates disposable lab certificates, starts both Hubs and waits for the policy definitions. Do not run arbitrary historical SQL migrations. The telemetry stack is included.

```bash
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-test-light OBS_PROCESSOR_COUNT=4
```

The light test submits 100 workflows using 10 VUs and audits durable completion. Stop here and investigate if it fails.

## 2. Submit one workflow manually

The default golden policy lab registers the routed `policy-unordered` v1 and `policy-partition-routed` v1 definitions in namespace `policy-benchmark`. It does not register the onboarding timer workflow. The synthetic policy activity waits about 75 ms and sets `Completed=true`; it does not contact a real tenant.

Use PowerShell 7 in a separate terminal:

```powershell
$base = 'http://127.0.0.1:5110'
$token = (Get-Content deploy/observability/.env |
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

[![Workflow execution waterfall](../../assets/architecture/fast-path-waterfall.svg)](../../assets/architecture/fast-path-waterfall.svg)

The first workflow turn schedules the routed activity. The matching owner commits its activity lease; the processor executes it. When a workflow slot is reserved and eligibility checks succeed, completion can atomically lease the next workflow turn and return it in the ACK. Otherwise normal matching resumes.

Open [Grafana](http://localhost:3001) and the [workflow monitor](http://localhost:3002). Check the active gRPC lanes, direct continuation outcomes and workflow history. The worker ingress is not a management API: use port 5110 for the start/status example.

## 4. Author your own workflow

Use the actual [policy workflow](../../../samples/offboarding/dotnet/WorkflowCore.Offboarding.Processor/PolicyBenchmarkWorkflows.cs) and [processor host](../../../samples/offboarding/dotnet/WorkflowCore.Offboarding.Processor/Program.cs) as templates. Register the C# definition and routed activity using `AddHubWorkflowRuntime`, keep definition/activity versions consistent, and publish compatible capabilities. The processor needs the worker endpoint and certificate, not PostgreSQL.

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

This excerpt uses the existing sample types; it is not a standalone project scaffold. See the [native authoring contract](../../runtime/hub-native-fluent-runtime.md).

## 5. Understand a durable workflow delay

The onboarding Provisioner registers `OnboardingTimerWorkflowV4` as `tenant-onboarding-timer` version 4. Its workflow definition uses the existing fluent builder:

```csharp
public sealed class OnboardingTimerWorkflowV4 : IWorkflow<OnboardingData>
{
    public string Id => "tenant-onboarding-timer";
    public int Version => 4;

    public void Build(IWorkflowBuilder<OnboardingData> builder) => builder
        .StartWith<ValidateTenant>().Input(step => step.TenantId, data => data.TenantId)
        .Output(data => data.Validated, step => step.Validated)
        .Delay(data => TimeSpan.FromSeconds(2))
        .Then<ProvisionTenantV4>().Input(step => step.TenantId, data => data.TenantId)
        .Output(data => data.WorkspaceId, step => step.WorkspaceId)
        .OnError(WorkflowErrorHandling.Retry, TimeSpan.FromSeconds(5))
        .Then<SendWelcome>().Input(step => step.TenantId, data => data.TenantId)
        .Output(data => data.WelcomeSent, step => step.WelcomeSent);
}
```

This is the [onboarding Provisioner sample](../../../samples/onboarding/dotnet/WorkflowCore.Provisioner.Workflows/OnboardingWorkflow.cs), not a definition loaded by the default policy lab. On each workflow snapshot commit, the processor sends the snapshot and effects to the Hub, and the Hub commits them to PostgreSQL before acknowledging. A delay commit stores the wake deadline. The waiting workflow releases its processor slot; the Hub scheduler wakes it when due, and ordinary matching later admits it to a processor with capacity. Due means eligible, not guaranteed to start at that exact instant.

The native dispatch envelope also has a `NotBefore` value for a delayed activity task. The Hub stores it as the task's `due_at`, which controls discovery and admission. It is separate from a workflow `Delay` timer, and the current fluent registration API does not expose a dispatch option for it.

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
