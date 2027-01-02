# Workflow scheduling internals

Scheduling determines **when work is eligible**. Matching determines **which compatible processor can execute it**. Admission decides whether a durable fenced lease may be granted.

The native processor computes the next workflow state and wake deadline. The Hub persists snapshots, dispatches and timers transactionally. The Hub scheduler reconciles due timers; it does not execute business handlers or select processors. Activity completions and eligible Hub event operations enter the normal matching path. The current remote processor slice does not include workflow `WaitFor` subscriptions.

```mermaid
sequenceDiagram
    participant P as Processor
    participant DB as PostgreSQL
    participant S as Scheduler
    participant M as Matcher
    P->>DB: Snapshot commit through Hub
    Note over DB: Persist timer or ready work
    S->>DB: Reconcile due timers
    DB-->>M: Advisory readiness hint
    M->>DB: Fenced admission
    Note over M,DB: Only committed leases may be delivered
```

The diagram abstracts the Hub API boundary; processors never connect directly to PostgreSQL. Notifications accelerate discovery but are not durable authority. Competing scheduler replicas must not create duplicate logical work; a restart must not lose a persisted deadline.

For implementation entry points see the [Hub scheduler source](../../../src/runtime/WorkflowCore.Hub.Scheduling) and [native runtime contract](../../runtime/hub-native-fluent-runtime.md). Changes should cover timer races, duplicate wakeups, failover and cancellation. Keep event-publication API behavior separate from processor `WaitFor` support.
