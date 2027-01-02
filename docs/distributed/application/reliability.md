# Retries and backoff

Durability does not imply exactly-once external effects. Make the handler safe to invoke again if a worker crashes after an external call but before committing its result.

The current remote processor supports a sequential Activity/Delay slice and the sequential `OnError` retry policy. Branch-based failure routing and saga compensation are outside that slice; standalone Workflow Core documentation does not extend Hub support.

| Failure | Response |
| --- | --- |
| Temporary dependency error | Apply a bounded retry policy for transient failures. |
| Permanent validation error | Stop or route to an explicit failure path. |
| Lost completion response | Let the transport reconcile/retry the result; do not blindly repeat the business action. |
| Lease takeover | Treat repeated external execution as possible; use downstream idempotency. |

Workflow Core exposes step-level retry through `OnError(WorkflowErrorHandling.Retry, TimeSpan...)`; see the [policy reference](../../error-handling.md). Do not infer built-in exponential backoff, jitter, circuit breakers or a dead-letter operator API from the fixed retry example. Where required, implement and test a bounded application-level policy, respecting the handler's cancellation token and avoiding nested retry amplification.

Choose a stable business idempotency key across intended repeats. Native dispatch identity is stable across transport retries and lease takeover, but a business retry may create a new dispatch. Test those cases separately. See [failover](../operations/failover.md) and [error handling](errors.md).
