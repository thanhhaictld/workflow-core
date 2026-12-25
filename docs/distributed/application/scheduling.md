# Task scheduling

Choose scheduling by business intent, not by which processor should run the task.

| Intent | Pattern |
| --- | --- |
| Start a new workflow immediately | Submit a versioned definition with an idempotency key using the native client (or the embedded host for embedded workflows). |
| Wait until later | Use the workflow's durable delay/sleep primitive. |
| Repeat work | Use the supported schedule/recurrence primitives with explicit stopping conditions. |
| Wait for an external decision | Use a correlated event wait rather than holding a thread or polling. |

See the [control structures](../../control-structures.md) for fluent syntax and the [native authoring contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md) for the tested native semantics. A timer deadline is eligibility, not a guarantee of execution at that instant: matching, processor capacity and recovery can add delay.

For independently submitted Hub tasks, consult the [master API contracts](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/api-and-configuration.md). Keep standalone task APIs distinct from workflow starts and routed activities. Master-only placement is explained in the [affinity guide](../architecture/processor-affinity.md).

Test delayed work across restarts, duplicate submissions and cancellation. See [scheduler internals](../architecture/scheduling.md) for durable timers.
