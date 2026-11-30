# Failure recovery runbook (development lab)

Start with [high availability](../architecture/high-availability.md). This is diagnostic guidance, not a production recovery guarantee.

## Diagnose

1. Check `make obs-ps`, Hub readiness and PostgreSQL availability. Verify the common REST endpoint and direct trusted owner addresses separately.
2. Inspect authenticated GET /api/hub/workers/transport-diagnostics on reachable Hubs: connected sessions, candidate credits, reservations, uncertain admissions and buffered candidates.
3. Compare owner epoch changes, reconnects, ready backlog and oldest ready age, expired task leases, attempts and completion latency. Separate matching takeover from task lease recovery.
4. Restore connectivity or a healthy Hub/DB endpoint. Allow durable reconciliation and fenced reclaim to proceed. Do not delete lease rows, refund attempts or reset credits merely because a stream is missing.
5. Verify durable workflow completion and inspect failed/dead-letter tasks before operator replay. Reconcile external side effects using stable dispatch identity.

## Validate the failure path

After preparing the local Release build and PostgreSQL schema, run the isolated correctness harness:

```powershell
pwsh -NoProfile -File scaling/benchmarks/hub-matching-failover-suite.ps1
```

It covers owner before-claim, after-claim and during-execution crashes, plus idle and executing worker hard-kills. See the [test matrix](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/failover-chaos-test-matrix.md).

For future performance qualification, run the golden 16-processor workload with 1,000 workflows, inject failures separately, and compare no-fault versus fault cohorts. Measure owner takeover, time to first new assignment, committed-but-undelivered lease age, uncertain credit settling, workflow completion and schedule-to-start p95/p99. Require complete durable accounting and reject stale commits. These are proposed acceptance measurements, not existing benchmark results.

Remaining unqualified cases include simultaneous Hub and worker crash, alive-but-partitioned processes, Kubernetes drain/eviction, downstream effect ambiguity and database promotion.
