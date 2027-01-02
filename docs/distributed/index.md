# Distributed Workflow Core Hub

The selected golden runtime is a **code-first .NET 10 orchestration engine with distributed dual-stream gRPC connectivity, partition-owned candidate matching, PostgreSQL fencing and atomic direct continuation**.

!!! important "Development lab"
    The source checkout contains the development launcher. For the versioned preview images, see the [preview Compose bundle](../../deploy/preview/README.md).

```bash
git clone https://github.com/thanhhaictld/outpost-oss.git
cd outpost-oss
git fetch origin
git switch master
make obs-setup
# Review local database/admin credentials in deploy/observability/.env.
make ups-4
```

[![Golden runtime architecture](../assets/architecture/golden-topology.svg)](../assets/architecture/golden-topology.svg)

Two Hubs, four matching partitions, four or sixteen processors (8 workflow and 8 activity slots each), a shared writable PostgreSQL primary, full telemetry. Both launch sizes load the same [Canonical profile](../../deploy/observability/golden.mk); there are no required transport flags.

[Latest verified runtime CI](https://github.com/thanhhaictld/outpost-oss/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/outpost-oss/actions/runs/47667045451).

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Execute your first real workflow | [Day 1](tutorials/day-1-first-workflow.md) |
| Scale from 4 to 16 processors | [Day 2: multi-Hub](tutorials/day-2-multi-hub.md) |
| Understand execution, matching and fencing | [Architecture](architecture/index.md) |
| Understand why the fast path reduces round trips | [Fast-path continuation](architecture/fast-path.md) |
| Connect workers outside the private network | [Connectivity](architecture/connectivity.md) |
| Route activities by region, node or labels (master / SSE) | [Processor affinity lab](tutorials/processor-affinity.md) |
| Deploy, monitor and diagnose | [Operations](operations/deployment.md) |
| Recover from crashes and graceful shutdown | [Failover](operations/failover.md) |
| Measure throughput and latency | [Benchmark worksheet](tutorials/benchmark-worksheet.md) |
| Inspect every golden flag | [Configuration reference](reference/configuration.md) |

## Guarantees and boundaries

Matching candidates and notifications are advisory. The owner must commit a fenced lease before delivering any assignment. A direct continuation is also a committed, fenced lease; it is not speculative execution. Business handlers run on processors. Failed transport responses are reconciled without blindly replaying a business operation.

The local lab verifies network isolation, mTLS and six lifecycle failures. It is not a production certification: the lab has one worker load balancer, shared lab credentials and a single PostgreSQL primary. Database HA, per-worker authorization and sustained-load performance must be validated separately. External effects are at least once.

[Follow the learning path](learning-path.md){ .md-button .md-button--primary }
