# Engineering archive and source index

The original `scaling/docs/` directory contains architecture decisions, investigations, experiment reports and CI references. **These remain in place** so source-code references, relative links and historical context do not break. This GitHub Pages site provides a reader-oriented structure without moving hundreds of linked diagrams and investigation artifacts.

The following is a curated map of the authoritative repository sources. Older investigations should not override the [current runtime](../architecture/index.md).

| Topic | Repository source |
| --- | --- |
| Hub runtime, candidate matching, failure recovery | [current-runtime.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/current-runtime.md) |
| Native C# registration and activity contracts | [hub-native-fluent-runtime.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/hub-native-fluent-runtime.md) |
| Workflow history and trace semantics | [execution-history.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/execution-history.md) |
| Scheduler/remote hosts | [hub-remote-scheduler-implementation.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/hub-remote-scheduler-implementation.md) |
| Admission and matching experiments | [hub-matching-claim-flow.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/hub-matching-claim-flow.md) |
| Native A–D SQL and receipt optimization | [native-commit-phased-optimization.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/native-commit-phased-optimization.md) |
| Single vs batch completion transaction experiment | [native-task-completion-batch-commit-experiment.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/native-task-completion-batch-commit-experiment.md) |
| PostgreSQL CPU and query analysis | [sql-cpu-statement-investigation.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/sql-cpu-statement-investigation.md) |
| Monitoring and dashboards | [operations-dashboard.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/operations-dashboard.md) |
| Production security/readiness | [production-readiness.md](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/production-readiness.md) |
| All historical docs, investigations and diagrams | [scaling/docs/ directory](https://github.com/thanhhaictld/workflow-core/tree/master/scaling/docs) |

**Contribution guideline:** Put narrative, maintained product documentation in `docs/distributed/`, where it is searchable and navigable on GitHub Pages. Put raw benchmark evidence, dated investigations and working RFCs in `scaling/docs/`; link to them from a curated website page when relevant. Update both the page and the corresponding navigation entry in `mkdocs.yml`.

## Source-of-truth convention

- `Makefile`: golden preset flags and launcher targets; inspect resolved Compose with `make obs-config`.
- `scaling/src/`: runtime behavior and wire contracts.
- `docs/distributed/`: maintained reader-facing documentation.
- `scaling/docs/` and `scaling/benchmarks/`: engineering decisions and measured evidence; historical experiments are not defaults.

When changing the golden preset or protocol, update the corresponding reference and architecture pages in the same PR. Link maintained sources on `master`; pin historical evidence to a commit or PR when necessary.
