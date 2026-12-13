# Error handling and compensation

Decide whether the failure is transient, permanent, or an incomplete business transaction. The native runtime delivers activity failures back to the workflow executor; workflow error policies determine the next business action.

- Retry a transient failure with an explicit interval and an application-defined limit where needed.
- Suspend when an operator decision is required, or terminate when no further work should run.
- Compensate previously completed business steps using a saga when rollback is not atomic across services.
- Treat cancellation and lease loss separately from business errors. Cancellation cannot undo an external effect that already occurred.

Use the [error policy reference](../../error-handling.md) and [saga transactions](../../sagas.md) for syntax. Compensation itself can fail or repeat: make compensating actions idempotent and record their outcomes. Use the [native authoring contract](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/hub-native-fluent-runtime.md) for the adapter boundary and [failover](../operations/failover.md) for transport failures.
