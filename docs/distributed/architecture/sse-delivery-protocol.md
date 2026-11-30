# Multiplexed SSE delivery protocol

Native processors use one direct stream per reachable elected Hub owner, shared by relevant namespaces, matching shards and task kinds. Session state and bounded result channels are in process memory. PostgreSQL holds committed task leases and matching-owner epochs, not SSE frames.

## Wire contract

Paths are relative to `/api/hub/workers/multiplexed-push`. The common authenticated REST endpoint serves topology discovery and task heartbeats/results; direct owner origins must be trusted and reachable.

| Method and path | Role |
| --- | --- |
| GET /topology | Discover shard owners |
| POST /topology/{partition} | Resolve or elect an owner |
| POST /sessions | Register processor incarnation, capabilities and independent activity/workflow limits |
| GET /sessions/{id}/events | Open SSE on the same owner process |
| PUT /sessions/{id}/grants | Offer sequenced shard credits under a captured owner epoch |
| DELETE /sessions/{id} | Stop admission on that session |
| POST /retired | Check whether an uncertain grant is safe to retire |

A grant offers one to four credits for one shard and task kind. The owner may combine candidates across grants/workers in a bounded SQL batch. After commit, the stream sends **grant.result**, with the grant identity, zero or more committed leases, and uncertainty status. It is not the older individual task.assigned event. Empty results release unused capacity; uncertain results reserve capacity until reconciled. Registration, grants and stream must reach the same process; generic round-robin routing cannot guarantee this.

```mermaid
sequenceDiagram
    participant W as Worker
    participant H as Direct Hub owner
    participant P as PostgreSQL
    participant R as Common REST endpoint
    W->>H: Register and open SSE
    W->>H: PUT sequenced grants
    H->>P: Fenced admission batch
    P-->>H: Committed leases
    H-->>W: grant.result
    W->>W: Validate and execute
    W->>R: Fenced REST heartbeat/result
    R->>P: Fenced mutation
```

## Failure semantics

Workers deduplicate active assignments by task ID and epoch, validate grant identity and expiry, and share independent activity and workflow budgets across owner connections. Running assignments are independent of the stream lifetime. A live worker reconciles uncertain grants using /retired, falling back to the common REST endpoint if the old owner is unreachable. SQL drains owner-fenced admission and checks for live leases. A restarted worker has a fresh identity and no persistent credit journal.

There is **no durable SSE replay**. A committed assignment lost before delivery is recovered through expiry and reclaim, not by replaying an old frame. Delivery failure may consume a retry attempt. Receipt tracking and same-epoch redelivery are proposed improvements, not current features.

| Implementation interval | Value |
| --- | --- |
| SSE keepalive | 4 s |
| SSE write deadline | 5 s |
| Worker read idle timeout | 12 s |
| Session TTL | 15 s |
| REST grant/session request deadline | 3 s |
| Grant admission deadline | 850 ms (cancellation may wait for admission) |
| Topology refresh | 2 s |
| Uncertain grant reconciliation | 1 s |
| Reconnect delay | 500 ms after cleanup |

These are implementation constants, not recovery SLOs. Load, locks, networking and cleanup may add delay.

Source: [HubMultiplexedPush](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/src/WorkflowCore.Hub.Gateway/HubMultiplexedPush.cs), [endpoints](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/src/WorkflowCore.Hub.Gateway/HubMultiplexedPushEndpoints.cs), [worker](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/src/WorkflowCore.RemoteExecution/HubPushProcessor.cs).
