# Workflow Core documentation

Build durable .NET workflows with the Distributed Workflow Hub or the original embedded Workflow Core engine.

## Distributed Hub — golden runtime

**Distributed gRPC + fast-path direct continuation** is the selected development and benchmarking architecture. Two active-active Hubs coordinate partition-owned matching; PostgreSQL owns every durable lease and commit. Remote processors connect to a single mTLS endpoint and do not require database credentials or private Hub networking.

[Start the golden lab](distributed/tutorials/day-1-first-workflow.md){ .md-button .md-button--primary }
[Explore the architecture](distributed/architecture/index.md){ .md-button }

!!! important "Run the golden branch"
    The Pages site is published from `master`; the validated runtime and launcher live on `experiment/distributed-connectivity`. Check out that branch before running these commands. The documentation publication does not promote runtime code to master.


[![Golden topology](assets/architecture/golden-topology.png)](assets/architecture/golden-topology.png)

[Latest verified runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/workflow-core/actions/runs/47667045451).

## Choose the correct runtime

| | Distributed Workflow Hub | Original Workflow Core |
| --- | --- | --- |
| Execution | Remote code-first .NET processors | Embedded workflow host |
| Durability | PostgreSQL task leases, revisions, inbox and history | Configurable persistence providers |
| Start | [Golden lab](distributed/operations/deployment.md) | [Getting started](getting-started.md) |
| Scale | [Two Hubs and remote processors](distributed/tutorials/day-2-multi-hub.md) | [Multi-node clusters](multi-node-clusters.md) |

The original engine tutorials remain unchanged; do not combine their host registration with the Hub-native processor.

## Learn and operate

- [Learning path](distributed/learning-path.md)
- [Fast-path continuation](distributed/architecture/fast-path.md)
- [Distributed connectivity and security](distributed/architecture/connectivity.md)
- [Recovery and failover](distributed/operations/failover.md)
- [Configuration](distributed/reference/configuration.md)
- [Performance tuning](distributed/operations/performance-tuning.md)
