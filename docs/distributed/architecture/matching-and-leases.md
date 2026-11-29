# Matching, task leases and SSE

## One execution cycle

```mermaid
sequenceDiagram
    participant App as Workflow API
    participant PG as PostgreSQL
    participant Hub as Partition owner
    participant W as Processor
    App->>PG: Commit ready workflow/task
    PG-->>Hub: Notification (advisory)
    W->>Hub: PUT sequenced workflow/activity grants over REST
    Hub->>Hub: Match eligible candidate + credit
    Hub->>PG: Atomic claim of selected IDs
    PG-->>Hub: Committed lease + new epoch
    Hub-->>W: SSE grant.result (committed leases)
    W->>W: Execute business step
    W->>Hub: REST commit (worker, epoch, revision)
    Hub->>PG: Fenced snapshot / inbox / history commit
```

### Partition ownership does not mean strict FIFO

`partition_id % matching_partition_count` determines **which Hub owner** coordinates a task's matching. It does not impose business ordering across all tasks in that partition. Worker capacity and application-specific dependencies can be satisfied independently. Hub quotas and strict FIFO/resource ordering are retired in the golden path; do not assume historical experiments provide supported ordering. Model dependencies explicitly or enforce business constraints in the application.

### What happens after failures?

| Failure | Recovery rule |
| --- | --- |
| Hub owner disappears before claim | Next owner reloads committed candidates and fresh worker credits |
| Hub crashes after PostgreSQL COMMIT, before SSE | Lease still exists; it is recovered through expiry/fencing |
| Processor disconnects | Existing committed leases remain authoritative; uncertain delivery is reconciled |
| Completion response is lost | Native workflow exact commit replay acknowledges an already-committed matching receipt; other result routes have their own contracts |
| PostgreSQL becomes unavailable | No in-memory-only admission or completion is allowed |

### What to measure

Monitor candidate admission latency, SQL claim duration, Npgsql pool waits, worker demand-to-assignment, schedule-to-start p95/p99, completion ACK p95/p99, expired leases and workflow completion p95/p99. Large batches may reduce database work per task while increasing the tail latency of individual assignments.

**Source of truth:** [Current runtime details](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/current-runtime.md) · [Claim-flow diagrams](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/hub-matching-claim-flow.md).

See [multiplexed SSE](sse-delivery-protocol.md) and [high availability](high-availability.md) for session identity, timing and failure windows.
