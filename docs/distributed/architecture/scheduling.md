# Workflow scheduling internals

Scheduling determines **when work is eligible**. Matching determines **which compatible processor can execute it**. Admission decides whether a durable fenced lease may be granted.

The native processor computes the next workflow state and wake deadline. The Hub persists snapshots, dispatches, timers and subscriptions transactionally. The embedded scheduler reconciles due timers and event readiness; it does not execute business handlers or select processors. Activity completions and events can make work ready without waiting for a polling interval.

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

For master implementation entry points see the [developer guide](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/developer-guide.md) and [scheduler source](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/src/WorkflowCore.Hub.Scheduling). For golden semantics see [architecture](index.md) and [matching and leasing](matching-and-leases.md). Changes should cover timer races, event-before-subscription, duplicate wakeups, failover and cancellation.
