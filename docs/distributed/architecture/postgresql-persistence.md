# PostgreSQL persistence and scaling boundary

All writable Hubs share one PostgreSQL authority. Candidate caches and notifications are advisory; the matching-owner generation and independent task lease epoch are checked in SQL. Workflow revisions, native commit receipts, inbox changes, activity dispatch and history are persisted through the fenced commit path.

The golden preset uses transaction-coupled coarse readiness notifications, bounded indexed reconciliation, candidate matching and cross-worker admission batches. Exact task-ID hints and the notification outbox dispatcher are disabled in that preset. Neither notifications nor SSE are a replayable task queue. Lost signals are recovered from durable rows.

Claim admission is bounded separately from worker execution. The golden local pool is 12 per Hub, with a claim gate of 3 and candidate admission concurrency of 2. Adding Hub replicas increases the potential total connection budget; monitor database CPU, WAL, locks and completion latency before scaling.

A read replica does not add write capacity. Database promotion requires fencing the previous primary and routing all Hubs to the new writable endpoint. The repository does not supply production PostgreSQL HA or cross-database workflow sharding.

See [configuration](../reference/configuration.md), [database topologies](../tutorials/day-2-postgresql.md) and [current runtime](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/current-runtime.md).
