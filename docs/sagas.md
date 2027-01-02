# Saga transactions

!!! warning "Standalone DSL reference"
    Compensation examples describe standalone Workflow Core semantics. Saga and branch-based compensation are not supported by the current remote Hub processor, which runs a sequential Activity/Delay slice.

A standalone Workflow Core saga associates completed steps with compensation handlers. If a later step fails, the engine can run those handlers in reverse order. A compensation is another business action and can fail or be repeated, so make it idempotent and record its outcome.

```csharp
builder
    .StartWith<CreateCustomer>()
    .Saga(saga => saga
        .StartWith<ReserveInventory>()
            .CompensateWith<ReleaseInventory>()
        .Then<ChargePayment>()
            .CompensateWith<RefundPayment>())
    .Then<SendConfirmation>();
```

This is standalone builder syntax. Do not register it as a Hub-native workflow until saga compensation is explicitly supported by the remote processor protocol and tests.
