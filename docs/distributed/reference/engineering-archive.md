# Engineering archive and source index

The original `docs/runtime/` directory contains architecture decisions, investigations, experiment reports and CI references. **These remain in place** so source-code references, relative links and historical context do not break. This GitHub Pages site provides a reader-oriented structure without moving hundreds of linked diagrams and investigation artifacts.

The following is a curated map of the authoritative repository sources. Older investigations should not override the [current runtime](../architecture/index.md).

| Topic | Repository source |
| --- | --- |
| Selected golden profile and CI evidence | [golden-state.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/golden-state.md) |
| Distributed connectivity implementation | [distributed-connectivity-experiment.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/distributed-connectivity-experiment.md) |
| Dual-stream gRPC transport experiment | [grpc-dual-stream-experiment.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/grpc-dual-stream-experiment.md) |
| Direct continuation | [native-direct-continuation-experiment.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/native-direct-continuation-experiment.md) |
| Hub runtime, candidate matching, failure recovery | [current-runtime.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/current-runtime.md) |
| Native C# registration and activity contracts | [hub-native-fluent-runtime.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/hub-native-fluent-runtime.md) |
| Workflow history and trace semantics | [execution-history.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/execution-history.md) |
| Scheduler/remote hosts | [hub-remote-scheduler-implementation.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/hub-remote-scheduler-implementation.md) |
| Admission and matching experiments | [hub-matching-claim-flow.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/hub-matching-claim-flow.md) |
| Native A–D SQL and receipt optimization | [native-commit-phased-optimization.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/native-commit-phased-optimization.md) |
| Single vs batch completion transaction experiment | [native-task-completion-batch-commit-experiment.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/native-task-completion-batch-commit-experiment.md) |
| PostgreSQL CPU and query analysis | [sql-cpu-statement-investigation.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/sql-cpu-statement-investigation.md) |
| Monitoring and dashboards | [operations-dashboard.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/operations-dashboard.md) |
| Production security/readiness | [production-readiness.md](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/docs/runtime/production-readiness.md) |
| Processor affinity P0–P6 (master/SSE) | [processor-affinity.md](https://github.com/thanhhaictld/workflow-core/blob/master/docs/runtime/processor-affinity.md) · [Pages guide](../architecture/processor-affinity.md) |
| All historical docs, investigations and diagrams | [docs/runtime/ directory](https://github.com/thanhhaictld/workflow-core/tree/experiment/distributed-connectivity/docs/runtime) |

**Contribution guideline:** Put narrative, maintained product documentation in `docs/distributed/`, where it is searchable and navigable on GitHub Pages. Put raw benchmark evidence, dated investigations and working RFCs in `docs/runtime/`; link to them from a curated website page when relevant. Update both the page and the corresponding navigation entry in `mkdocs.yml`.

Owner-directed SSE, native-only offboarding and the persistence microbenchmarks are historical controls, not the golden remote-worker launch instructions. Their measured numbers remain tied to their original workloads and commits.
