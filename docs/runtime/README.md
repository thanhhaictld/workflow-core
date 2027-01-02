# Runtime design and operating notes

OutPost.Framework has one execution architecture. Applications submit work to the Hub. The Hub stores durable workflow state and leases in PostgreSQL, matches work to processors, schedules wakeups and commits results. Processors keep the fluent builder and executor. The Monitor reads Hub APIs.

The [distributed-only migration tracker](distributed-only-migration.md) records approved scope, implementation phases, breaking changes and verification evidence. Start with it when reviewing removals or migration status.

## Current contracts

| Document | Purpose |
| --- | --- |
| [Architecture](../distributed/architecture/index.md) | Hub, PostgreSQL and processor ownership |
| [Native fluent runtime](hub-native-fluent-runtime.md) | .NET processor registration, supported Activity/Delay slice, snapshots and recovery |
| [API and configuration](api-and-configuration.md) | Hub API, SDK and runtime settings |
| [Scheduling](hub-remote-scheduler-implementation.md) | Hub-owned scheduler and remote processors |
| [Execution history](execution-history.md) | Durable state transitions and recorded attempts |
| [Operations](../distributed/operations/deployment.md) | Current Hub operating boundaries and signals |
| [Security](../distributed/application/authorization.md) | Runtime trust boundaries and development limitations |
| [Processor affinity](../distributed/architecture/processor-affinity.md) | Transport-qualified distributed placement behavior |

## Historical reports and proposals

The following reports and design notes are kept as engineering history. They can describe an experiment, proposal or earlier implementation and do not establish current behavior. Verify all claims against the current source, tests and [runtime CI contract](ci-primary-architecture.md).

- [Golden runtime and current profile](golden-state.md) and [current runtime evidence](current-runtime.md)
- [Matching and lease investigations](hub-matching-claim-flow.md), [candidate scale benchmark](hub-matching-scale-benchmark.md) and [PostgreSQL performance review](postgresql-4k-review-2026-11-15.md)
- [SSE push design](hub-push-matching-design.md), [SSE push benchmark](hub-push-benchmark-2026-11-14.md), [SSE task/batch distributor notes](sse-task-distributor.md) and [candidate admission experiments](hub-partition-candidate-matching-plan.md)
- [Batch matching and SSE notes](hub-parallel-shard-admission-mvp.md), [multi-partition matching](hub-matching-multi-partition.md) and [event-gated drain](hub-matching-event-gated-drain.md)
- [Historical embedded scheduler proposal](hub-embedded-scheduler-final-plan.md)
- [Throughput investigations](throughput-investigation-report.md), [workflow latency comparison](workflow-p95-claim-completion-ab.md) and [offboarding benchmark](offboarding-unconstrained-benchmark.md)
- [Cadence-inspired design and evidence](cadence-inspired-scaling-design.md) and [evidence index](cadence-inspired-evidence/README.md)

The direct PostgreSQL worker architecture and its code are retired. Its old design notes are not a supported runtime or a way to access Hub-managed state. The migration preserves existing migrations and database data; it does not convert legacy workflow instances.
