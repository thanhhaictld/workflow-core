# Benchmark reports

This directory stores benchmark reports and captured evidence. Reusable runners
that still support Make or GitHub Actions live in [`tools/perf`](../tools/perf/README.md).
One-off experiment harnesses were removed from the active tree. Their source is
still available at baseline revision
`ac7983251d0bfd7946ecab95677759351d4a7706` under the former
`scaling/benchmarks/` paths.

## Reports

- [gRPC grant delivery](reports/grpc-grant-delivery/report.md) — before and
  after workflow throughput, latency and PostgreSQL CPU.
- [Batch admission](reports/hub-batch-admission/report.md) — synthetic query
  comparison, correctness checks and captured PostgreSQL evidence.
- [Audit export](reports/hub-audit-export/report.md) — full-row export query
  shape and output-equivalence findings.
- [Completion write cost](reports/completion-write-cost/report.md) — query
  plans and bounded write-attribution evidence.
- [Candidate enrichment](reports/candidate-enrichment-stage-b/report.md) —
  excluded comparison attempts and their telemetry limitations.
- [PostgreSQL efficiency](reports/postgres-efficiency/report.md) — bounded
  SQL findings and limits on application-level conclusions.
- [Stale statistics diagnosis](reports/stale-statistics-diagnosis/report.md) —
  isolated query-plan diagnosis.
- [Task-ID hint qualification](reports/task-id-hints-stage-3/report.md) —
  controlled comparison, rollout decision and raw run evidence.
- [Native commit phases](reports/native-commit-phases/report.md)
- [Native completion commit](reports/native-completion-commit-ab/report.md)
- [Native direct continuation](reports/native-direct-continuation/report.md)
- [Archived workflow results](reports/results/)

Each report records the workload and source revision, explains what the result
does and does not establish, and preserves relevant evidence. Generated runs
belong under `artifacts/perf/` and are not checked in automatically.
