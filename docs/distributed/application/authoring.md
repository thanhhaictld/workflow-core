# Workflow and activity authoring (.NET 10)

A workflow definition identifies a versioned graph of steps. Workflow data is mapped into step inputs and outputs. In the native Hub, ordinary steps execute inside a workflow turn; registered routed activities execute as separately leased work on compatible processors.

Start from the [Day 1 sample](../tutorials/day-1-first-workflow.md), then open the [native authoring contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md).

The following is a registration fragment for an existing processor application, not a standalone project. Types and the configuration provider must be defined by your application.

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

Configure transport and certificates using the [golden connectivity guide](../architecture/connectivity.md). Use the native `HubWorkflowClient` for start, event and status-change operations; do not start `IWorkflowHost` in a native processor. Embedded applications use [the original host setup](../../getting-started.md).

Keep older definition and activity versions registered while their runs are active. Test payload and snapshot compatibility before replacing code under an existing version. For primitive syntax see [activities](../../activities.md) and [control structures](../../control-structures.md).
