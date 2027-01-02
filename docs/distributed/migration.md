# Migrate to the distributed runtime

OutPost.Framework now has one workflow execution model: applications use Hub APIs and remote processors execute registered workflow code. This guide summarizes the breaking changes for applications moving from the embedded Workflow Core runtime.

## Move workflow execution into a processor

The embedded host and its persistence providers are no longer shipped. Calls that started an `IWorkflowHost`, submitted runs directly to that host, published host events, or configured embedded storage must move to the Hub client and a registered processor. Keep workflow definitions and activity implementations in the processor application.

Register the workflow and routed activities with the Hub processor runtime:

```csharp
services.AddHubWorkflowRuntime(options =>
{
    options.HubUrl = configuration["HubUrl"]!;
    options.Token = configuration["HubToken"]!;
    options.WorkflowConcurrency = 8;
    options.ActivityConcurrency = 16;
})
    .AddWorkflow<OnboardingWorkflow, OnboardingData>("onboarding", partitions: 32)
    .AddActivity<ProvisionTenant>("onboarding", "provision-tenant", version: 2, activity =>
    {
        activity.Input(step => step.TenantId)
                .Output(step => step.WorkspaceId);
    });
```

Use the `HubWorkflowClient` or the existing Hub REST/SDK contract to start workflows, publish events, change status, and read runs. The fluent builder and executor remain in the processor process. See [workflow authoring](application/authoring.md), the [first workflow tutorial](tutorials/day-1-first-workflow.md), and the [Hub client quick start](application/quick-start.md) for complete examples.

The standalone `WorkflowCore.DSL` package and host-independent extensions remain available. Their availability does not mean that the Hub loads DSL definitions or supports every standalone workflow construct. The current remote execution slice is sequential Activity/Delay; check the [compatibility reference](application/reference.md) before changing workflow versions.

## Move database ownership to the Hub

Applications, processors, and Monitor do not connect to PostgreSQL. Run the Hub Server with its database configuration, apply the ordered SQL migrations using the documented deployment workflow, and configure processors and Monitor with Hub URL and authentication settings. Direct database worker projects, embedded providers, storage/lock/queue implementations, EF startup, and their local samples have been removed.

The existing migration files and database contents are preserved. This change does not transform embedded workflow instances into Hub workflows. Plan historical instance handling separately; do not reset or repurpose a database as a migration step.

## Use the Hub-backed Monitor

Monitor now reads definitions, workflow runs, affinity, and operational views through Hub APIs. Its local workflow, event, management, definition archive, and database inspection endpoints were removed. Use Hub-backed Monitor pages and Hub client/API operations for supported actions. Removed local routes do not all have one-to-one replacements; update callers to the relevant Hub contract instead of keeping a local Monitor URL.

Configure Monitor with `WORKFLOW_HUB_URL` and `WORKFLOW_HUB_TOKEN`. Monitor readiness reports unavailable Hub configuration or backend failures rather than returning locally stored or invented workflow data.

## Update local development commands

The old `api`, `worker`, `remote-worker`, `db-ef`, `db-undo`, and `db-reset` tasks are retired. The supported local stack uses Hub, processor, Monitor API, and UI processes, plus ordered SQL provisioning:

```powershell
pwsh -NoProfile -File ./scripts/dev.ps1 bootstrap
pwsh -NoProfile -File ./scripts/dev.ps1 up
```

For individual processes, use `hub`, `processor`, `monitor`, and `ui`. Use `db-up`, `db-schema`, `db-down`, and `db-logs` for the dedicated development database. Use `test` only with `WFC_TEST_PG` set to an isolated database provisioned with the current ordered migrations. The script help lists the current commands and configuration.

## Retired projects and preserved contracts

The embedded hosting APIs, default providers, core samples, host-dependent testing helpers, provider projects under `src/core/providers`, direct PostgreSQL worker runtime, and legacy scaling samples are gone. Remove those package/project references and replace embedded-host test fixtures with processor or direct engine tests appropriate to the behavior under test.

Hub REST and SDK contracts, the worker protocol, durable state, current migration baseline, lease fencing, retries, snapshot compatibility, and the existing distributed execution modes remain in place. External activity effects remain at least once, so applications still need idempotency or reconciliation for those effects.
