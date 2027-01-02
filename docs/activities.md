# Activities in Hub processors

In the distributed runtime, an activity is a registered step that the Hub persists as separate work and assigns to a compatible processor. The workflow definition and step implementation remain in processor code.

```csharp
services.AddHubWorkflowRuntime(options =>
{
    options.HubUrl = configuration["HubUrl"]!;
    options.Token = configuration["HubToken"]!;
})
    .AddWorkflow<OnboardingTimerWorkflowV4, OnboardingData>("onboarding")
    .AddActivity<ProvisionTenantV4>("onboarding", "provision-tenant", version: 4, activity =>
    {
        activity.Input(step => step.TenantId)
                .Output(step => step.Provisioned)
                .Output(step => step.WorkspaceId);
    });
```

The step body runs on a processor that advertises the matching Hub, activity type and version. Input and output mappings are registered with the step type and serialized as portable JSON. Keep old activity versions registered while active workflow instances may still dispatch them.

The old embedded `GetPendingActivity` and `SubmitActivitySuccess` host APIs are retired. Application code submits work and manages workflows through Hub clients; processors receive durable assignments through the worker protocol. The Hub owns retries, leases and durable activity history.

See [workflow and activity authoring](distributed/application/authoring.md), [Hub native compatibility](distributed/application/reference.md), and the [onboarding sample](distributed/tutorials/day-1-first-workflow.md).
