# Distributed Workflow Core Hub

The selected golden runtime is a **code-first .NET 10 orchestration engine with distributed dual-stream gRPC connectivity, partition-owned candidate matching, PostgreSQL fencing and atomic direct continuation**.

!!! important "Run the golden branch"
    The Pages site is published from `master`; the validated runtime and launcher live on `experiment/distributed-connectivity`. Check out that branch before running these commands. The documentation publication does not promote runtime code to master.

```bash
git clone https://github.com/thanhhaictld/workflow-core.git
cd workflow-core
git fetch origin
git switch experiment/distributed-connectivity
make obs-setup
# Review local database/admin credentials in scaling/observability/.env.
make ups-4
```

[![Golden runtime architecture](../assets/architecture/golden-topology.png)](../assets/architecture/golden-topology.png)

Two Hubs, four matching partitions, four or sixteen processors (8 workflow and 8 activity slots each), a shared writable PostgreSQL primary, full telemetry. Both launch sizes load the same [Canonical profile](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/golden.mk); there are no required transport flags.

[Latest verified runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/workflow-core/actions/runs/47667045451).

## Master branch scope

The old direct-PostgreSQL runtime is retired on master. The monitor reads Hub-native APIs; only Hub infrastructure needs database credentials. The [master retirement notes](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/retire-direct-postgres-runtime.md) explain the compatibility boundary and retained migration history. This does not change the experimental golden branch described above.

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Execute your first real workflow | [Day 1](tutorials/day-1-first-workflow.md) |
| Scale from 4 to 16 processors | [Day 2: multi-Hub](tutorials/day-2-multi-hub.md) |
| Understand execution, matching and fencing | [Architecture](architecture/index.md) |
| Understand why the fast path reduces round trips | [Fast-path continuation](architecture/fast-path.md) |
| Connect workers outside the private network | [Connectivity](architecture/connectivity.md) |
| Deploy, monitor and diagnose | [Operations](operations/deployment.md) |
| Recover from crashes and graceful shutdown | [Failover](operations/failover.md) |
| Measure throughput and latency | [Benchmark worksheet](tutorials/benchmark-worksheet.md) |
| Inspect every golden flag | [Configuration reference](reference/configuration.md) |

## Guarantees and boundaries

Matching candidates and notifications are advisory. The owner must commit a fenced lease before delivering any assignment. A direct continuation is also a committed, fenced lease; it is not speculative execution. Business handlers run on processors. Failed transport responses are reconciled without blindly replaying a business operation.

The local lab verifies network isolation, mTLS and six lifecycle failures. It is not a production certification: the lab has one worker load balancer, shared lab credentials and a single PostgreSQL primary. Database HA, per-worker authorization and sustained-load performance must be validated separately. External effects are at least once.

[Follow the learning path](learning-path.md){ .md-button .md-button--primary }
