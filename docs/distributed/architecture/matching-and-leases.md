# Matching, task leases and distributed gRPC

## One execution cycle

```mermaid
sequenceDiagram
    participant App as Workflow API
    participant PG as PostgreSQL
    participant G as Connectivity gateway
    participant Hub as Matching owner
    participant W as Remote processor
    App->>PG: Commit ready workflow/task
    PG-->>Hub: Notification (advisory)
    W->>G: Control stream, credits + opaque owner session
    G->>Hub: Local dispatch or batched peer RPC
    Hub->>PG: Atomic claim of selected IDs
    PG-->>Hub: Committed lease + new epoch
    Hub-->>G: Grant result
    G-->>W: Control stream assignment
    W->>W: Execute business step
    W->>G: Execution stream, fenced result
    G->>Hub: Forward direct-continuation offer if remote
    Hub->>PG: Atomic activity result + optional continuation lease
    PG-->>Hub: Commit
    Hub-->>G: Completion ACK
    G-->>W: ACK + optional next workflow lease
    W->>G: Fenced workflow snapshot commit
    G->>PG: Commit snapshot / inbox / history
```

Both streams share a processor session and capacity ledger. Heartbeats and
recovery still use the same public endpoint over restricted HTTPS. All
durable leases and mutations remain fenced in PostgreSQL.

### Partition ownership does not mean strict FIFO

`partition_id % matching_partition_count` determines **which Hub owner** coordinates a task's matching. It does not impose business ordering across all tasks in that partition. Worker capacity and application-specific dependencies can be satisfied independently. Use appropriate persisted resource policies if strict business constraints are required by your application.

### What happens after failures?

| Failure | Recovery rule |
| --- | --- |
| Hub owner disappears before claim | Next owner reloads committed candidates and fresh worker credits |
| Hub crashes after PostgreSQL COMMIT, before delivery | Lease still exists; it is recovered through expiry/fencing |
| Processor disconnects | Existing committed leases remain authoritative; uncertain delivery is reconciled |
| Completion response is lost | Exact, fenced replay acknowledges the already-committed result |
| PostgreSQL becomes unavailable | No in-memory-only admission or completion is allowed |

### What to measure

Monitor candidate admission latency, SQL claim duration, Npgsql pool waits, worker demand-to-assignment, schedule-to-start p95/p99, completion ACK p95/p99, expired leases and workflow completion p95/p99. Large batches may reduce database work per task while increasing the tail latency of individual assignments.

**Source of truth:** [Current runtime details](https://github.com/thanhhaictld/workflow-core/blob/thanhhaictld/hub-memory-candidates-luna/scaling/docs/current-runtime.md) · [Claim-flow diagrams](https://github.com/thanhhaictld/workflow-core/blob/thanhhaictld/hub-memory-candidates-luna/scaling/docs/hub-matching-claim-flow.md).
