# Human / user tasks

Use a durable event wait to model an approval, review or manual action. This is an application pattern, not a built-in task inbox, assignment UI or authorization service.

```mermaid
flowchart LR
    A[Create approval record] --> B[Durable event wait]
    U[Authorized user] --> C[Application approval API]
    C --> D[Publish correlated event]
    D --> B
    B --> E[Evaluate decision and continue]
```

1. Create a durable approval record with a unique correlation key.
2. Wait for a named event using the workflow's event primitive.
3. In your application API, authenticate and authorize the reviewer against that exact record; validate the decision and prevent duplicate or conflicting responses.
4. Publish the event using the native client's `PublishEventAsync` (embedded: `IWorkflowHost.PublishEvent`).
5. Map event data into the workflow, then branch on approval or rejection. Define expiry, cancellation and escalation behavior explicitly.

See [external events](../../external-events.md) and [control structures](../../control-structures.md) for syntax. In the native Hub, the waiting workflow releases its execution slot and durable subscriptions correlate incoming events. Use the [native contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md) for event payload and replay semantics.

Test event-before-subscription, duplicate event delivery, unauthorized decisions and an approval arriving near its deadline. The application must own reviewer permissions, audit and any user-facing task list.
