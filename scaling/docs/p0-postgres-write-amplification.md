# P0: PostgreSQL write amplification

Baseline: `7a81d9563df6625daf22f48cb6d6ae753e0fba94` (master at experiment start).
Status: baseline instrumentation only; no runtime changes or measured improvement yet.

## First experiment

Run the existing manual **Workflow Hub SSE Stress - 1000 Workflows 16 Processors**
workflow on this branch. It retains the existing two Hubs, four matching shards,
16 processors and verified 1,000-completion cohort. The workload is
tenant-offboarding-fast, not a routed parallel-activity benchmark. Keep the
native A-D flags at their existing defaults for the baseline.

The stress workflow now tests the reporter, captures read-only before/after
PostgreSQL 17 statistics, verifies completions using the existing API gate,
and emits write-amplification.json with:

- SQL calls, affected/returned rows, statement WAL bytes/records/full-page
  images, shared blocks dirtied/written and cumulative execution time;
- cluster WAL and database transaction/tuple counters per completed workflow;
- statement fingerprints ranked by WAL and heuristic table families.

Snapshots reject PostgreSQL restarts, statistics resets, statement eviction
and negative deltas. They do not reset any counters or export SQL text.
Cluster WAL and statement WAL are not additive. Background activity, statistics
flush delay and profiling overhead remain part of the measurement.

## Next controlled A/B

1. Repeat baseline controls on equivalent isolated Compose stacks; record
   runner capacity, commit, configuration, throughput, p95/p99, retries, WAL
   and CPU. Include the actual routed four-activity onboarding workload in a
   separate matched cohort before generalizing.
2. Investigate the highest WAL and call fingerprints against current source,
   separating admission, completion, snapshot, history, and notification
   work. Existing A-D flags and migration 040 are not new optimizations.
3. Select one narrowly scoped runtime change; compare OFF/ON/ON/OFF with
   equivalent data, activity durations, concurrency and durability. Avoid
   changing unrelated flags simultaneously.
4. Proposed acceptance: at least 10% reduction in the targeted cost per
   completed workflow, no material throughput/p95/p99 regression across
   stable controls, and no lost completions or duplicate durable effects.
   The threshold is a proposed experiment criterion, not a measured result.
5. Run primary native runtime integration and SSE owner-failover tests on
   the exact candidate commit before recommending promotion.

## Non-negotiable invariants

Do not move task ACK, revision validation, authoritative snapshot or required
history outside their fenced transaction. Preserve lease epochs, event-lane
ordering, lost-response replay, and recovery after commit-before-send.
Do not revive per-task exact-ID notifications (migration 040). Do not remove
an index or disable notification triggers merely to improve synthetic WAL.
No merge into master or deployment is part of this baseline commit.

References: [native commit A-D experiments](native-commit-phased-optimization.md),
[completion diagnosis](investigations/hub-completion-wakeup-query-optimization-20261115.md),
[exact-ID retirement](decision-retire-exact-task-id-hints.md),
[primary CI contract](ci-primary-architecture.md).

## P0.1: compact receipt single-variable ABBA

Baseline run [47372299490](https://github.com/thanhhaictld/workflow-core/actions/runs/47372299490)
completed 1,000/1,000 at 24.182 workflows/s, 38.749s p95 and 39.332s p99.
Cluster WAL was 37,968.866 bytes/workflow and SQL calls 110.41/workflow.
Task queue accounted for 18,591.829 statement WAL bytes/workflow and 66.6%
of cumulative SQL execution time. This is one shared-runner baseline.

Use the existing compact retry receipt flag (phase D) alone: OFF/ON/ON/OFF
on the same runner, 40 warmup and 1,000 measured workflows each, fresh
disposable PostgreSQL volume per stage, 2 Hubs, 4 shards, 16 processors.
A/B/C flags stay OFF in every arm. Both Hubs run the same source.
No new runtime change or default promotion is needed to test this hypothesis.
The profiler now separates completion, admission, heartbeat, insertion and
other task updates using normalized SQL shapes. Mixed CTEs are attributed
to the whole statement; categories are not proof of individual table writes.

CI: .github/workflows/p0-compact-receipt-abba.yml. The push trigger is
restricted to this branch and workflow path; manual dispatch is available
where GitHub permits it. The report measures stored receipt bytes, WAL by
lifecycle, CPU, throughput and tail latency; it audits completed task receipt
format, history completion uniqueness and retry counts. The candidate must
reduce cluster WAL by at least 10%, with <=5% average throughput/latency
regression, <=20% OFF control drift on the selected metrics and equal durable
work counts. These are proposed screening gates, not production certification.
The experiment does not establish routed activity performance or external
exactly-once guarantees. Run native replay and failover tests before promotion.
