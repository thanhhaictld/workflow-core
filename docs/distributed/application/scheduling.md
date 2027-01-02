# Task scheduling

The Hub owns durable scheduling. Choose a supported workflow delay when a running workflow must pause. Use a separate task submission contract when an application is scheduling standalone Hub work.

| Intent | Pattern |
| --- | --- |
| Start a workflow now | Submit a versioned definition with an idempotency key through the native Hub client. |
| Pause a supported workflow | Use the sequential workflow `Delay` primitive. |
| Start an activity task later | Use the native dispatch contract that carries `NotBefore`, when available to that caller. |

## Workflow delay

The processor evaluates the workflow and commits its snapshot, activity dispatches and timer intent to the Hub. The Hub writes the snapshot and related effects to PostgreSQL in one transaction and acknowledges the committed revision. A delay stores a wake deadline and releases the processor's workflow slot. The Hub scheduler later wakes the due workflow; ordinary matching and admission still determine when a processor runs it. A due deadline is eligibility, not an execution-time guarantee.

The [onboarding timer v4 sample](../tutorials/day-1-first-workflow.md#5-understand-a-durable-workflow-delay) shows the fluent syntax and the processor → Hub → PostgreSQL flow. Remote execution currently supports a sequential Activity/Delay slice. Standalone control-structure documentation does not extend that Hub-native support.

## Native activity dispatch `NotBefore`

The native dispatch envelope can carry a `NotBefore` timestamp. The Hub stores it in the task's `due_at` field and uses it for candidate discovery and admission. Once the deadline passes, normal matching still checks capability, placement, lease and capacity rules. This is distinct from a workflow Delay timer: it defers activity-task eligibility rather than pausing a workflow pointer. The processor's fluent registration API does not expose a user-facing dispatch option for `NotBefore`; do not invent one in application code.

See [scheduler internals](../architecture/scheduling.md) for durable timer behavior and [API contracts](../../runtime/api-and-configuration.md) for the Hub task APIs.
