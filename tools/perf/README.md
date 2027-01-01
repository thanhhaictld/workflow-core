# Performance tools

This directory contains the small set of runners still used by repository
workflows, Make targets, and documented local checks. Their generated output
defaults to `artifacts/perf/`.

## Current runners

- `hub-matching-failover-suite.ps1` and `hub-push-failover.ps1` run the Hub
  owner and worker failover scenarios.
- `hub-affinity-abba.py` runs paired processor-affinity trials.
- `hub-push-load.py`, `hub-push-metrics.sql`, and `k6-start-workflows.js`
  collect workload and durable-completion measurements.
- `hub-matching-scale-analyze.py` validates and summarizes a complete matching
  trial matrix.
- `native-commit-phases/`, `native-completion-commit-ab/`, and
  `native-direct-continuation/` hold the .NET harnesses called by existing CI
  workflows and local scripts.

Keep one-off experiment code out of this directory. Retired harnesses remain
available in Git history, while their findings and captured evidence live in
[`benchmarks/reports`](../../benchmarks/README.md).
