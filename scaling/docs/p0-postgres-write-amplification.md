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
