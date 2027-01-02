# Workflow execution lifecycle and state

The Hub persists durable state; processors execute workflow turns and activity bodies. The following is a conceptual model rather than the full PostgreSQL schema.

| Identity | Responsibility |
| --- | --- |
| Definition ID/version | Registered executable definition; a run retains its version |
| Workflow ID and snapshot revision | Durable instance and optimistic state version |
| Execution pointer | Runtime occurrence of a step, including repeated loop iterations |
| Task ID and lease epoch | Runnable work and fenced execution authority |
| Dispatch key | Identity of a native activity dispatch |
| Inbox, subscription and timer | Durable inputs and wake conditions |
| Attempt and history | Execution evidence and lifecycle progression |

```mermaid
flowchart TD
    A[Submit workflow] --> B[Persist initial work]
    B --> C[Match and commit workflow lease]
    C --> D[Processor executes workflow turn]
    D --> E[Commit snapshot and dispatch or wait]
    E --> F[Match and lease activity]
    F --> G[Execute and persist activity result]
    G --> H[Inbox and next workflow turn]
    H --> D
    E --> I[Timer or external event]
    I --> H
    E --> J[Terminal workflow state]
```

Snapshot commits fence the current task lease and expected workflow revision. Matching ownership is a separate epoch from the task lease; neither should be substituted for the workflow revision. An activity completion records a durable inbox result. Direct continuation can atomically grant the next workflow lease on the qualified golden path; otherwise work returns through normal matching.

Read [matching and leasing](matching-and-leases.md), [scheduling](scheduling.md) and [fast path](fast-path.md). Check the current [native runtime contract](../../runtime/hub-native-fluent-runtime.md), migrations and tests before changing durable contracts. SSE-specific placement behavior is documented separately in [processor affinity](processor-affinity.md).
