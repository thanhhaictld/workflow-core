# Error handling and compensation

The current remote processor slice supports sequential Activity/Delay workflows and the `OnError` retry policy shown by the onboarding sample. Hub lease recovery and transport retries protect durable execution state; they do not guarantee exactly-once external effects.

- Use bounded retry intervals for transient activity failures.
- Make activity handlers idempotent or reconcile downstream effects after a processor crash.
- Treat lease loss and cancellation separately from a business failure. Cancellation cannot undo an external effect that already happened.
- Do not assume branch-based failure routing, saga compensation, or other Workflow Core constructs work in Hub processors. Those constructs remain documented for the standalone DSL/engine, not this remote execution slice.

See [retries and backoff](reliability.md), the [standalone error policy reference](../../error-handling.md), and the [native runtime contract](../../runtime/hub-native-fluent-runtime.md). Compensation is not an implemented Hub processor capability.
