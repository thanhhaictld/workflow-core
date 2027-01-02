# Error handling

!!! warning "Standalone DSL reference"
    The full policy set below describes the standalone Workflow Core builder and JSON/YAML DSL. The remote Hub processor currently supports a sequential Activity/Delay slice and the sequential retry policy; it does not support saga compensation or arbitrary workflow branches.

In the standalone builder, a step can select retry, suspend, terminate or compensation behavior. For the current remote slice, use a bounded retry interval for sequential activity failures:

```csharp
builder
    .StartWith<ProvisionTenant>()
        .OnError(WorkflowErrorHandling.Retry, TimeSpan.FromSeconds(5))
    .Then<SendWelcome>();
```

The Hub retries work after lease expiry and reconciles uncertain completion acknowledgements. These transport and lease retries are separate from the business retry policy configured with `OnError`. External side effects can run more than once; use downstream idempotency or reconciliation.

Standalone DSL definitions can also express policies in JSON or YAML:

```yaml
Id: provision-tenant
StepType: MyApp.ProvisionTenant, MyApp
ErrorBehavior: Retry
RetryInterval: '00:00:05'
```

The removed embedded host's global `OnStepError` event and in-memory quarantine behavior are not part of the distributed runtime. Use Hub status and operational APIs for real backend state; do not replace missing information with local synthetic results.
