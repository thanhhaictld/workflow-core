# Day 2 — PostgreSQL authority, high availability and write scale

The golden stack uses PostgreSQL 17 as the sole writable authority for tasks, owner epochs, workflow revisions, inbox, history and notification outbox. The two Hubs share this primary; isolated workers never connect to the database.

## 1. Golden deployment

```mermaid
flowchart LR
    W[Remote gRPC processors] --> L[L4 worker ingress]
    L --> A[Hub A]
    L --> B[Hub B]
    A <-->|Private peer gRPC| B
    A --> P[(Writable PostgreSQL primary)]
    B --> P
```

Hub failover is not PostgreSQL failover. During database unavailability neither Hub may admit or commit work only in memory.

## 2. Add a standby for database HA

A standby replicates WAL; it does not become a second writable lease authority. The supplied golden Compose stack does not provision a database HA controller or test database promotion. Use a managed PostgreSQL service or an independently tested HA deployment.

```mermaid
flowchart LR
    H[All writable Hubs] --> E[Stable primary endpoint]
    E --> P[(Active primary)]
    P -. WAL replication .-> S[(Standby)]
    M[Optional read-only analytics] --> S
```

Promotion must fence the old primary, promote one standby, redirect the write endpoint and reconnect Hubs. Asynchronous replication can lose acknowledged writes; synchronous replication changes commit latency and availability characteristics. Decide based on RPO/RTO and test restore/failover before production.

Read-only diagnostics on the appropriate node:

```sql
SELECT pg_is_in_recovery();
SELECT application_name, state, sync_state, sent_lsn, replay_lsn, replay_lag
FROM pg_stat_replication;
```

Run migrations against the active writable primary only. Never claim tasks or decide lease retirement from stale replicas.

## 3. Scale writes

Independent databases per tenant/region require explicit namespace placement and routing, migration and failure semantics. The current connectivity router distributes work across owners of one database, not multiple independent writable workflow stores. Multi-primary workflow sharding is future architecture.

| Topology | Supplied golden lab? | Benefit |
| --- | --- | --- |
| 2 Hubs + 1 primary | Yes | Hub HA and partition matching |
| Primary + standby | External provisioning | Database HA/read offload |
| Independent writable shards | Not implemented | Potential aggregate write scale |

## 4. Measure the actual bottleneck

Watch PostgreSQL CPU, WAL bytes per completed workflow, connection waits, query/lock latency, deadlocks and admission throughput alongside workflow p95/p99. Increasing Hub or processor replicas does not automatically improve database capacity.

[Deployment](../operations/deployment.md) · [Performance tuning](../operations/performance-tuning.md) · [PostgreSQL replication documentation](https://www.postgresql.org/docs/17/warm-standby.html)
