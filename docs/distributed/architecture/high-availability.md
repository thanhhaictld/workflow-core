# High availability and failure boundaries

The golden lab has two Hub replicas, four matching shards, one nginx instance and one writable PostgreSQL primary. A shard has one elected owner at a time; this is not strict FIFO. PostgreSQL fencing prevents stale owners from admitting tasks and stale task epochs from committing results.

```mermaid
flowchart LR
    W[Processors] --> LB[REST load balancer]
    LB --> A[Hub A]
    LB --> B[Hub B]
    W <-->|Direct SSE and grants| A
    W <-->|Direct SSE and grants| B
    A --> P[(PostgreSQL primary)]
    B --> P
```

| Failure | Current recovery |
| --- | --- |
| Hub disappears before claim | Other Hub acquires owner epoch; reloads candidates and credits |
| Hub dies after commit but before SSE | Task lease persists; no replay; expiry and reclaim |
| SSE disconnect while executing | Worker may continue via REST, subject to task lease |
| Worker hard-kill | Fresh incarnation registers; old leases expire |
| Lost NOTIFY | Indexed reconciliation |
| Single nginx failure | Common REST and topology unavailable; direct streams alone cannot sustain progress |
| PostgreSQL unavailable | No authoritative admission or completion |

Owner lease is 8 seconds with 2-second renewals. Initial task claim lease is 45 seconds; heartbeat interval is 10 seconds. A lost committed assignment may wait for the remaining lease duration plus discovery and re-admission; these constants do not guarantee an RTO.

## Production boundary

The lab is not infrastructure HA. Deploy redundant ingress and an HA PostgreSQL service with one fenced writable primary. Preserve owner-specific routing and TLS/authentication. The existing nginx config special-cases the older push-sessions events path, not multiplexed-push; direct owner streams are the supported native path. If proxying those streams, configure no buffering and no mid-stream retry and ensure registration/grants/events reach the same process. No proxy implementation changes are implied here.

External effects remain at least once: use stable dispatch keys and downstream idempotency. Do not shorten or release leases merely because a stream broke. Acknowledgements and same-epoch redelivery are future protocol work.

The [five-scenario failover suite](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/failover-chaos-test-matrix.md) checks correctness in a small lab; sustained chaos, simultaneous failures, real node eviction, network partitions and recovery p95/p99 are not qualified. See [failure recovery](../operations/failure-recovery.md).
