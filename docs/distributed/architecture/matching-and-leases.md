# Matching, task leases and distributed gRPC

[![Fast-path waterfall: matching, activity completion, direct continuation and fallback](../../assets/architecture/fast-path-waterfall.png)](../../assets/architecture/fast-path-waterfall.png)

## Normal admission

1. A start, native commit, timer or event creates a ready task transactionally.
2. Matching owners discover eligible task metadata in bounded indexed pages. Notifications/outbox reduce discovery delay; reconciliation covers missed hints and expired leases.
3. Processors advertise free workflow/activity credits on their control RPC. The gateway routes grants using opaque logical-owner sessions and owner epochs.
4. The owner selects compatible candidates, batches eligible IDs and performs fenced claim transactions. Definition/version and task eligibility are checked in PostgreSQL.
5. Only committed leases return to the gateway and processor. The processor executes under the granted task epoch and its local slot ledger.
6. Completion/commit uses the execution RPC. A result may grant a next workflow lease through [direct continuation](fast-path.md); otherwise matching handles the next ready task.

## Ownership and execution capacity

A matching partition is `task.partition_id % matching_partition_count`. Four matching partitions route work across the two Hubs. Partition ownership is not business FIFO. Independent activity and workflow budgets are shared across every logical owner. Credits are one-shot; uncertain delivery keeps the relevant reservation until retirement is proven.

The matching-owner epoch protects admission; the task lease owner/epoch protects heartbeat and durable results; workflow revision fences snapshot commits. A grant sequence and logical owner session identify recovery even after connectivity Hub replacement.

## Placement policy on master

The master/SSE runtime additionally supports [processor affinity](processor-affinity.md). Its candidate filtering and epoch-bound PostgreSQL admission are separate from the golden gRPC path described here; do not assume direct continuation supports affinity until that path is integrated and tested.

## Failures

| Failure | Durable response |
| --- | --- |
| Lost notification | Bounded indexed reconciliation |
| Owner lost before commit | New owner discovers work; stale owner cannot admit |
| Committed lease lost before delivery | Expiry and fenced reclaim |
| Worker disconnect | Reconnect, preserve running capacity, reconcile uncertain grants |
| Completion ACK lost | Exact frozen-result retry or durable retirement proof |
| Database unavailable | No in-memory-only durable admission or commit |

See [lifecycle recovery](../operations/failover.md) for verified scenarios. Heartbeats, registration, failure reporting and retirement use restricted HTTPS at the same worker ingress.
