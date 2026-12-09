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

## P0.2: skip empty subscription SQL

P0.1 run [47374629223](https://github.com/thanhhaictld/workflow-core/actions/runs/47374629223)
passed its benchmark gates: total WAL -17.71%, completion WAL -75.04%, stored
receipt bytes -90.35%, throughput +1.59% (within control drift). Keep compact
receipts ON in every P0.2 cohort, but do not change production defaults.

The only varying flag is WFC_HUB_NATIVE_SKIP_EMPTY_SUBS_SQL. It skips the
subscription DELETE when the existing-subscription lookup is false, and
MatchEvents when the incoming subscription list is empty. Do not skip
the existing-subscription lookup, event lane, inbox delivery, timer
processing, task fencing, or terminal cleanup. Other native flags B/C remain OFF.

Run OFF/ON/ON/OFF, 40 warmup and 1,000 measured offboarding workflows per arm,
fresh disposable PostgreSQL per arm, two Hubs, four matching shards, 16 processors.
The profiler separately attributes subscription DELETE and event-match INSERT
statements; the terminal DELETE remains intentionally. Report total calls,
targeted calls, PostgreSQL and Hub CPU, WAL, throughput and p95/p99.
Screening gates: at least 50% reduction of the combined targeted SQL calls
and 5% reduction of total calls, at most 5% WAL/latency/throughput regression,
20% OFF control drift maximum and identical durable work counts.
These are proposed thresholds, not measured outcomes.

CI also runs real PostgreSQL native runtime and compact receipt tests in both
subscription modes, with compact receipts ON. The concurrent event publication,
repeated wait, timer, inbox and replay tests are required because the measured
offboarding workload never subscribes. No remote fan-out, failover or
production promotion is implied. Benchmark job must wait for correctness job.

## Experiment program tracking

Repository branch: perf/p0-postgres-write-amplification.
Do not merge or change production defaults until qualified separately.
Record exact commit, run ID, configuration, per-arm measurements, correctness
results, control drift, acceptance gates and final decision for each experiment.
A rejected or inconclusive experiment is a valid documented outcome; do not
tune acceptance thresholds after observing the result.

| Phase | Hypothesis | Current state |
|---|---|---|
| P0.1 | Compact completion receipt | Benchmark accepted for further validation |
| P0.2 | Skip empty subscription SQL | Benchmark accepted for further validation (run 47377412331) |
| P0.3 | Reduce admission transaction overhead | Benchmark accepted for further validation (run 47380860329) |
| P0.4 | Reduce native snapshot persistence cost | Benchmark accepted for further validation (run 47468501332) |
| P0.5 | Improve durable execution history write efficiency | Rejected for promotion: P99 +30.56% (run 47469743873) |

P0.1 completed result (run 47374629223, commit 7e0702e05812eadea8792292968d9a8ddd4fd9f3):
OFF/ON means, 1000 workflows per arm, 4 arms, 16 processors, 2 Hubs, 4 shards:
throughput 24.979/25.376 workflows/s; p95 38369.366/37391.919 ms;
p99 39083.914/38108.765 ms; cluster WAL 38525.257/31702.092 bytes/workflow;
completion WAL 8957.881/2235.807 bytes/workflow; admission WAL
3531.075/3528.774 bytes/workflow; SQL calls 110.924/111.097 per workflow;
PostgreSQL CPU 39.232/37.335 ms/workflow; Hub CPU 39.863/39.487 ms/workflow;
stored receipt 1741.011/168 bytes/task. All four arms had 1000 successful
workflows, 4000 completed tasks, 21000 history events and no extra attempts.
OFF throughput drift +2.27%, WAL drift +0.24%. All gates passed.
Verdict candidate-for-further-validation; throughput difference lies within
control drift. No failover or routed activity claim. Evidence from CI logs:
https://github.com/thanhhaictld/workflow-core/actions/runs/47374629223/artifacts/15860818015

For each subsequent phase, use a branch-scoped push-triggered workflow, matched
OFF/ON/ON/OFF controls, durable audit and current primary integration tests.
Keep a fixed baseline of preceding accepted candidates only when independently
qualified for the test configuration; no stacking unvalidated changes.
Do not remove required history, fencing, retry receipts, or recovery signals
to manufacture a benchmark gain. If correctness fails, diagnose from logs,
fix the implementation or harness on this branch, and rerun; never bypass
the failing gate. If the cost hypothesis fails, document and reject it.

### P0.2 completed result (run 47377412331)

Commit fcadd9fa894239746dc99234675b69017092a34c. CI success.
[Run](https://github.com/thanhhaictld/workflow-core/actions/runs/47377412331);
[artifact](https://github.com/thanhhaictld/workflow-core/actions/runs/47377412331/artifacts/15861453921).
Real PostgreSQL integration tests passed 12/12 in each mode, zero skipped.
Compact receipt remained enabled, B/C disabled. Four fresh volumes, 40 warmup
and 1000 measured workflows per arm, 16 processors, 2 hubs, 4 shards.

| Arm | Throughput WF/s | P95 ms | P99 ms | Completed tasks | History events | Extra attempts |
|---|---:|---:|---:|---:|---:|---:|
| off1 | 25.5839 | 36880.632 | 37399.660 | 4000 | 21000 | 0 |
| on1 | 25.4262 | 37697.457 | 38413.634 | 4000 | 21000 | 0 |
| on2 | 25.9959 | 36631.736 | 37290.154 | 4000 | 21000 | 0 |
| off2 | 25.6116 | 36771.927 | 37380.652 | 4000 | 21000 | 0 |

| Metric | OFF mean | ON mean | Change | OFF drift |
|---|---:|---:|---:|---:|
| throughput WF/s | 25.598 | 25.711 | +0.44% | +0.11% |
| p95 ms | 36826.279 | 37164.597 | +0.92% | -0.29% |
| p99 ms | 37390.156 | 37851.894 | +1.23% | -0.05% |
| cluster WAL B/WF | 31713.267 | 31444.698 | -0.85% | +0.14% |
| completion WAL B/WF | 2232.010 | 2216.035 | -0.72% | +0.43% |
| admission WAL B/WF | 3533.138 | 3538.782 | +0.16% | +0.10% |
| SQL calls/WF | 110.803 | 103.718 | -6.39% | -0.43% |
| PG CPU ms/WF | 37.812 | 35.660 | -5.69% | -2.16% |
| Hub CPU ms/WF | 39.479 | 38.840 | -1.62% | +3.06% |
| receipt bytes/task | 168 | 168 | 0% | 0% |
| subscription DELETE calls/WF | 5 | 1 | -80% | 0% |
| event match calls/WF | 3 | 0 | -100% | 0% |
| targeted calls/WF | 8 | 1 | -87.5% | 0% |

All eight predeclared gates passed: controls stable, targeted SQL reduction,
total SQL reduction, WAL non-regression, fixed compact receipt, latency and
throughput non-regression, identical durable work counts. All 4000 workflows
completed, exactly one terminal event per workflow; receipt format verified.
Verdict: candidate-for-further-validation. No meaningful throughput gain
established; shared runner and no subscriptions in measured workload.
Event delivery correctness tested separately, no routed activities or failover.
Evidence from CI logs, artifact metadata verified (raw ZIP not inspected).
Production flags remain unchanged.

### P0.3: cross-worker candidate admission batching

The existing selected-ID admission SQL has already been optimized (see
[investigation](investigations/postgres-4k-post-integration-benchmark-luna.md)).
Do not repeat that rewrite. Instead isolate WFC_HUB_CANDIDATE_CROSS_WORKER_BATCH,
default false in direct Compose, previously enabled in the golden lab preset
but not isolated by the P0.1/P0.2 runs. HubCandidateAcquisition groups picked
reservations from multiple workers by matching owner and calls the existing
fenced ClaimCandidateBatchAsync transaction with per-item worker, capabilities,
pins and observed epoch. Preserve the owner generation, lease attempt/history,
ambiguous commit reconciliation and durable ACK before SSE.
Prior implementation report notes combined multi-session crash/lost-response
and takeover validation remains incomplete.

Fixed flags: compact receipts and skip-empty-subscription SQL ON; B/C OFF;
cross-worker batching OFF/ON/ON/OFF only. Same direct Compose topology as P0.2
(2 Hubs, 4 shards, 16 processors, 200 VUs, 40 warmup/1000 measured per arm,
fresh DB). Keep candidate backpressure explicitly OFF in both arms to match
direct Compose baseline. Do not change admission concurrency or lease semantics.
Real PostgreSQL native and candidate admission integration suite in both modes
before benchmarking; preserve existing durability audits.

Predeclared gates: >=10% fewer admission statement calls/workflow, >=3% fewer
database commits/workflow, <=5% throughput/p95/p99/WAL regression, <=20%
OFF drift, same durable work counts, zero extra attempts and duplicate terminal
events. Database commits include background activity; admission rows/call is
a proxy for batch fill. Report admission execution time, CPU, WAL and latency
as secondary metrics. No proof of combined crash/lost-response failover or
routed activity performance; qualify separately before promotion.
Runtime defaults unchanged. Negative or inconclusive outcome is valid.

### P0.3 completed result (run 47380860329)

Commit 7059d945e992a77055f80256078d54a7a03d133a.
[CI run](https://github.com/thanhhaictld/workflow-core/actions/runs/47380860329).
[p0-admission-abba-1000](https://github.com/thanhhaictld/workflow-core/actions/runs/47380860329/artifacts/15862394338)
Both jobs succeeded; 44/44 integration tests in each mode, no skipped tests.

| Arm | WF/s | p95 ms | p99 ms | Extra attempts |
|---|---:|---:|---:|---:|
| off1 | 30.1646 | 30872.762 | 31528.370 | 0 |
| on1 | 31.8713 | 28588.290 | 29127.577 | 0 |
| on2 | 35.8403 | 25713.172 | 26425.643 | 0 |
| off2 | 27.3476 | 34324.288 | 35419.034 | 0 |

| Metric | OFF mean | ON mean | Change | OFF drift |
|---|---:|---:|---:|---:|
| WF/s | 28.756 | 33.856 | +17.73% | -9.34% |
| p95 ms | 32598.525 | 27150.731 | -16.71% | +11.18% |
| p99 ms | 33473.702 | 27776.610 | -17.02% | +12.34% |
| cluster WAL B/WF | 31302.277 | 30962.355 | -1.09% | -0.01% |
| completion WAL B/WF | 2213.591 | 2132.769 | -3.65% | -0.23% |
| admission WAL B/WF | 3551.818 | 3634.971 | +2.34% | -0.76% |
| SQL calls/WF | 102.809 | 81.959 | -20.28% | +0.25% |
| PG CPU ms/WF | 27.700 | 19.967 | -27.92% | +2.91% |
| Hub CPU ms/WF | 30.201 | 23.457 | -22.33% | +7.63% |
| admission calls/WF | 3.294 | 0.346 | -89.50% | +0.73% |
| admission rows/call | 1.214 | 11.580 | +853.57% | -0.73% |
| database commits/WF | 31.404 | 25.279 | -19.50% | +0.68% |
| admission execution ms/WF | 4.740 | 5.391 | +13.73% | +3.29% |

All screening gates passed. Each arm completed 1000 workflows, 4000 tasks,
21000 history events, zero extra attempts. Receipt bytes/task 168, subscription
DELETE 1/WF, match 0/WF in both modes. Verdict candidate-for-further-validation.
Admission statement elapsed time increased despite fewer calls; throughput
and latency controls drifted materially but within predeclared 20% limit.
Shared runner; database commits include background traffic, rows/call proxy
for batch fill. No combined crash/lost-response failover or routed workload
qualification. Evidence from CI logs and artifact metadata, not raw ZIP.
No production default changes.

### Combined P0.1–P0.3 20k regression qualification (requested 2026-12-05)

This is a separate scale regression experiment, not a replacement for P0.4/P0.5.
Compare original P0 flags OFF against all three accepted candidates ON.
Four matched cohorts OFF/ON/ON/OFF, **20,000 measured workflows per cohort**
(80,000 measured total), 40 warmup per arm, fresh disposable PostgreSQL volumes,
same runner, 2 hubs, 4 matching shards, 16 processors, 200 VUs, same runtime
commit. Other flags remain fixed as P0.3 (B/C OFF, backpressure OFF). Increase
k6 submit duration to 30m and drain deadline to 3600s; job timeout 180m.
No changes to runtime defaults or master. Correctness suite in both modes
before load. Audit every completed native snapshot for all three business
step flags, exactly 4 completed tasks and 21 history events per workflow,
exactly one terminal event per workflow, no extra attempts or noncompleted
tasks, and expected receipt format.

Predeclared gates: at least 10% lower cluster WAL and admission SQL calls,
at least 5% lower total SQL calls, at least 3% lower database commits per
completed workflow, no more than 5% regression in throughput, p95/p99,
PostgreSQL or Hub CPU per workflow; OFF drift <=20% on throughput, latency,
SQL calls, commits and WAL. Exact durable work counts required. CI failure
is distinct from a negative benchmark verdict. Report all metrics and arms.
No claim of remote activity, external side-effect, or failover qualification.
Shared runner and synthetic workload limit generalization. Preserve artifacts
and append result to this ledger; workflow `.github/workflows/p0-20k-regression.yml`.

#### 20k regression result — completed 2026-12-05

Run [47463542912](https://github.com/thanhhaictld/workflow-core/actions/runs/47463542912),
exact commit `2215af64b63484e68c10e9fc45600f796d41db52`.
Both correctness and benchmark jobs succeeded; 44/44 PostgreSQL integration
tests in each mode (88 executions, zero failed/skipped).
[Artifact 15909822461](https://github.com/thanhhaictld/workflow-core/actions/runs/47463542912/artifacts/15909822461).
Evidence verified from job logs and artifact metadata; raw artifact ZIP not inspected.

| Arm | Completed | Elapsed s | WF/s | P95 ms | P99 ms | Receipt bytes | Tasks | History | Extra attempts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| off1 | 20000 | 577.8850 | 34.6090 | 533296.895 | 539866.839 | 139461433 | 80000 | 420000 | 0 |
| on1 | 20000 | 404.4620 | 49.4484 | 340829.281 | 346223.781 | 13440000 | 80000 | 420000 | 0 |
| on2 | 20000 | 406.4644 | 49.2048 | 343840.828 | 348970.289 | 13440000 | 80000 | 420000 | 0 |
| off2 | 20000 | 586.4618 | 34.1028 | 539045.463 | 549534.014 | 139526546 | 80000 | 420000 | 0 |

| Metric | OFF mean | ON mean | Change | OFF drift |
|---|---:|---:|---:|---:|
| throughputWorkflowsPerSec | 34.356 | 49.327 | +43.58% | -1.46% |
| workflowP95Ms | 536,171.179 | 342,335.055 | -36.15% | +1.08% |
| workflowP99Ms | 544,700.427 | 347,597.035 | -36.19% | +1.79% |
| clusterWalBytesPerWorkflow | 46,936.635 | 35,330.653 | -24.73% | +2.15% |
| completionWalBytesPerWorkflow | 9,124.349 | 2,223.375 | -75.63% | +0.02% |
| admissionWalBytesPerWorkflow | 6,420.364 | 4,538.148 | -29.32% | +0.33% |
| sqlCallsPerWorkflow | 109.401 | 79.754 | -27.10% | +0.00% |
| pgCpuMsPerWorkflow | 39.593 | 24.492 | -38.14% | +1.44% |
| hubCpuMsPerWorkflow | 32.397 | 21.066 | -34.97% | +1.70% |
| storedReceiptBytesPerTask | 1,743.675 | 168.000 | -90.37% | +0.05% |
| subscriptionDeleteCallsPerWorkflow | 5.000 | 1.000 | -80.00% | +0.00% |
| subscriptionMatchCallsPerWorkflow | 3.000 | 0.000 | -100.00% | +0.00% |
| subscriptionSqlCallsPerWorkflow | 8.000 | 1.000 | -87.50% | +0.00% |
| admissionCallsPerWorkflow | 3.390 | 0.199 | -94.14% | +0.01% |
| admissionRowsPerCall | 1.180 | 20.149 | +1607.50% | -0.01% |
| dbCommitsPerWorkflow | 37.792 | 30.530 | -19.22% | +0.03% |
| admissionExecMsPerWorkflow | 5.362 | 4.106 | -23.42% | +1.98% |
| durableHistoryEvents | 420,000.000 | 420,000.000 | +0.00% | +0.00% |
| completedTasks | 80,000.000 | 80,000.000 | +0.00% | +0.00% |

All 12 predeclared/report gates passed: stable controls, admission calls
reduction >=10%, commits reduction >=3%, WAL non-regression and reduction
>=10%, receipt payload present, total SQL calls reduction >=5%, PG/Hub CPU
non-regression, latency non-regression, throughput non-regression and equal
durable work counts. All 80,000 measured workflows completed, 320,000 native
tasks, 1,680,000 history events, zero failed workflows, extra attempts,
duplicate terminal events, invalid snapshots or invalid task/history counts.
Per-arm SQL audit and k6 checks succeeded; OFF legacy and ON compact receipts
verified. ON throughput drift -0.49%, OFF -1.46%, WAL OFF drift +2.15%.
Mean server-window elapsed 582.1734s OFF versus 405.4632s ON (-30.35%).

Verdict: **candidate-for-further-validation**; no regression detected in the
measured 20k-per-arm synthetic workload. The combined candidates produce
+43.58% throughput, -24.73% WAL/WF, -38.14% PostgreSQL CPU/WF, and -34.97%
Hub CPU/WF. This is a matched comparison at one runtime commit with flags
OFF versus ON, not an independent comparison against master or an attribution
of each candidate's marginal benefit. P95/P99 are submission-to-completion
under a burst backlog, not per-activity processing latency. No production
SLO, routed activities, external side effects, crash/lost-response failover,
long-duration retention or production readiness claim. Shared runner;
SQL families heuristic, admission rows/call proxy, commits include background
traffic; CPU and WAL measurement windows differ. Production defaults unchanged.
P0.4 and P0.5 remain separate pending experiments.

### P0.4: native snapshot column compression (predeclared)

Snapshot codec metadata reuse is already benchmarked (snapshot-contract-reuse-throughput.md);
do not repeat it. The authoritative snapshot update is in HubNativeWorkflowStore.CommitAsync,
with revision, receipt, history and fenced task ACK in the same transaction. Test only
PostgreSQL JSONB column compression: explicit PGLZ (OFF) vs LZ4 (ON) for
wfc_scale.hub_workflow.native_snapshot in disposable benchmark databases.
No migration, default changes, runtime source changes, serialization format changes
or suppressed writes. Historical phase D used a low-compression snapshot to isolate
receipt storage, not this compression comparison.

Use existing real native CommitAsync benchmark phase D with opt-in deterministic mixed
structured metadata and opaque payload, 64 history events per commit, 512 independent
commits per arm, eight parallel callers, fresh schema-cloned database per arm,
OFF/ON/ON/OFF. Fixed compact receipts, skip-empty-subscriptions and cross-worker flag ON;
B/C OFF, batch history ON, prepare-history-before-transaction OFF, event lane subscriptions.
Matching is outside this persistence benchmark. Run native runtime, compact receipt
and inbox batch integration tests with both compression policies on separate fresh DBs.
Verify every stored snapshot equals the original JSONB, revision 1 and expected status,
every snapshot uses the specified compressor, all expected history and completed task
counts; keep exact replay/fencing and event delivery tests. Report throughput, commit
p95/p99, PostgreSQL CPU, WAL, logical and stored snapshot bytes and control drift.
Acceptance: >=10% reduction in PG CPU/commit OR >=10% reduction in snapshot storage;
no >5% regression in throughput, p95, p99, WAL or the other cost metric; <=20%
OFF drift across those metrics. Negative/inconclusive outcome valid. This synthetic
large snapshot persistence probe does not establish end-to-end throughput or benefit
for small/uncompressible snapshots; before rollout validate a representative mixed
workload, storage compatibility and operational migration/rollback. P0.5 follows
only after documenting this result. P0.4 does not alter production defaults.

#### P0.4 completed result — 2026-12-05

[Run 47468501332](https://github.com/thanhhaictld/workflow-core/actions/runs/47468501332), exact commit
`64b5a62b4f65e1520455a923218e322c042b301e`.
[Artifact 15910841673](https://github.com/thanhhaictld/workflow-core/actions/runs/47468501332/artifacts/15910841673).
CI success, 13/13 native integration tests in each compressor mode, no failures or skips.
All 2048 measured commits completed; 131072 expected history rows; every stored
snapshot equals original JSONB and has revision 1 and the expected compressor/status.
All receipts 168 bytes. Per-arm logs:

| Arm | Commits/s | p50 ms | p95 ms | p99 ms | PG CPU ms/commit | WAL B/commit | Stored B | History rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| off1 | 181.641 | 40.635 | 58.427 | 120.057 | 9.566 | 137920.506 | 65203 | 32768 |
| on1 | 210.148 | 34.912 | 48.869 | 113.833 | 7.818 | 132544.963 | 59998 | 32768 |
| on2 | 207.825 | 35.62 | 48.438 | 110.184 | 7.59 | 132516.041 | 59998 | 32768 |
| off2 | 181.102 | 40.923 | 57.729 | 117.69 | 9.8 | 138034.035 | 65203 | 32768 |

| Metric | OFF | ON | Change | OFF drift |
|---|---:|---:|---:|---:|
| throughputPerSecond | 181.371 | 208.986 | +15.23% | -0.30% |
| commitP50Ms | 40.779 | 35.266 | -13.52% | +0.71% |
| commitP95Ms | 58.078 | 48.654 | -16.23% | -1.19% |
| commitP99Ms | 118.874 | 112.008 | -5.78% | -1.97% |
| pgCpuMsPerWorkflow | 9.683 | 7.704 | -20.44% | +2.45% |
| walBytesPerWorkflow | 137,977.270 | 132,530.502 | -3.95% | +0.08% |
| snapshotStoredBytes | 65,203.000 | 59,998.000 | -7.98% | +0.00% |
| snapshotLogicalBytes | 128,451.000 | 128,451.000 | +0.00% | +0.00% |
| averageReceiptBytes | 168.000 | 168.000 | +0.00% | +0.00% |
| pgObservedCommits | 1,028.000 | 1,028.000 | +0.00% | +0.00% |
| pgBlockHits | 489,866.000 | 486,851.500 | -0.62% | -0.09% |
| pgBlockReads | 0.000 | 3.500 | n/a | n/a |
| pgIoReads | 95.500 | 8.000 | -91.62% | n/a |
| pgIoWrites | 3,544.500 | 6,457.500 | +82.18% | n/a |
| pgIoFsync | 0.000 | 0.000 | n/a | n/a |
| pgDiskReadBytes | 4,096.000 | 0.000 | -100.00% | n/a |
| pgDiskWriteBytes | 152,096,768.000 | 147,963,904.000 | -2.72% | +14.38% |

All six gates passed (stable controls, target cost reduction, throughput and tail
non-regression, cost non-regression, durable audit). Verdict **candidate-for-further-validation**.
LZ4 improves PG CPU/commit by 20.44%, snapshot storage by 7.98%, throughput by
15.23%; WAL by 3.95%. OFF throughput drift -0.30%, CPU +2.45%, WAL +0.08%.
PG I/O counters are cluster-wide and affected by asynchronous flushing/checkpoints;
PG IO writes rose 82.18%, while cgroup disk bytes written fell 2.72%; do not
infer reliable I/O savings. Single runner, fresh schema-cloned DBs on same instance,
deterministic shared synthetic 128451-byte snapshot, persistence-only workload,
no end-to-end or small snapshot qualification. Evidence from job logs and artifact
metadata, raw ZIP not inspected. No migration or production default changes.
P0.5 will keep PGLZ fixed for a clean history-only comparison (P0.4 is not yet
qualified for end-to-end workloads).

### P0.5: typed native history arrays (predeclared)

Existing history batching uses a JSON envelope and jsonb_array_elements WITH ORDINALITY,
256 rows per chunk. Earlier golden-native-commit-prep-ab workflow explored moving
serialization before transaction; do not repeat that experiment. Compare the existing
batch path against typed integer/text arrays and multi-array UNNEST WITH ORDINALITY,
keeping identical column values, SQL NULL vs JSON null behavior, sequence, chunk size,
transaction, fence, snapshot revision and receipt ACK. Individual scope and payload
remain JSONB, no journal pruning. New WFC_HUB_NATIVE_TYPED_HISTORY_ARRAYS defaults OFF.
Fixed batch history ON, prepare-history-before-transaction OFF, compact receipt,
skip-empty-subscription SQL and cross-worker ON, B/C OFF, PGLZ fixed (LZ4 remains
a separate candidate, not yet qualified across workload types).
Use native CommitAsync microbenchmark D with deterministic 320 history events per
commit (crosses chunk boundary), small snapshots, 256 measured commits per arm,
eight concurrent callers, OFF/ON/ON/OFF with separate fresh schema-cloned databases.
Every commit must have exact ordered pointer/payload history, correct snapshot and revision,
and expected receipt/task counts. Dedicated integration test checks all history fields,
SQL/JSON null semantics, three chunks, rollback when later chunk fails, exact replay
and stale epoch rejection; run native runtime, event lane, inbox and receipt tests
in both modes. Predeclare >=10% lower PG CPU/commit OR >=10% higher throughput;
no >5% regression in PG CPU, throughput, p95, p99 or WAL; <=20% OFF drift on those
metrics. All durable audits required. CI success is not benchmark acceptance.
This isolates history-heavy persistence, not end-to-end or external activity delivery
performance. No runtime default change or master merge.

#### P0.5 completed result — 2026-12-05

[Run 47469743873](https://github.com/thanhhaictld/workflow-core/actions/runs/47469743873), exact commit
`5c059ac732d110ebf3c81892ab494c7127492390`.
[Artifact 15910519933](https://github.com/thanhhaictld/workflow-core/actions/runs/47469743873/artifacts/15910519933).
CI success, 17/17 integration tests in each mode (34 total), zero failed/skipped.
All 1024 measured commits completed, 327680 history records; all 1024 ordered
history pointer/payload sequences verified, correct snapshot and revision,
168-byte receipts. Dedicated test verifies field and null semantics, multi-chunk
ordering, rollback after a later-chunk constraint violation, replay and stale epoch.

| Arm | Commits/s | p50 ms | p95 ms | p99 ms | PG CPU ms/commit | WAL B/commit | Verified histories | History rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| off1 | 122.073 | 60.228 | 87.09 | 195.686 | 14.165 | 340447.832 | 256 | 81920 |
| on1 | 128.773 | 55.322 | 78.344 | 257.276 | 12.938 | 340051.938 | 256 | 81920 |
| on2 | 129.234 | 54.192 | 77.936 | 259.175 | 12.626 | 340434.688 | 256 | 81920 |
| off2 | 120.941 | 61.065 | 85.75 | 199.866 | 14.293 | 340324.398 | 256 | 81920 |

| Metric | OFF | ON | Change | OFF drift |
|---|---:|---:|---:|---:|
| throughputPerSecond | 121.507 | 129.004 | +6.17% | -0.93% |
| commitP50Ms | 60.647 | 54.757 | -9.71% | +1.39% |
| commitP95Ms | 86.420 | 78.140 | -9.58% | -1.54% |
| commitP99Ms | 197.776 | 258.226 | +30.56% | +2.14% |
| pgCpuMsPerWorkflow | 14.229 | 12.782 | -10.17% | +0.90% |
| walBytesPerWorkflow | 340,386.115 | 340,243.313 | -0.04% | -0.04% |
| averageReceiptBytes | 168.000 | 168.000 | +0.00% | +0.00% |
| pgObservedCommits | 516.000 | 516.000 | +0.00% | +0.00% |
| pgBlockHits | 885,786.500 | 887,450.000 | +0.19% | -0.07% |
| pgBlockReads | 0.000 | 1.000 | n/a | n/a |
| pgIoReads | 134.000 | 17.500 | -86.94% | +13200.00% |
| pgIoWrites | 4,555.000 | 8,923.000 | +95.89% | n/a |
| pgIoFsync | 0.000 | 0.000 | n/a | n/a |
| pgDiskReadBytes | 0.000 | 2,048.000 | n/a | n/a |
| pgDiskWriteBytes | 177,840,128.000 | 182,136,832.000 | +2.42% | +5.21% |

Five of six acceptance gates passed: stable controls, target cost reduction,
throughput non-regression, cost non-regression, durable audit.
Tail latency non-regression failed: P99 +30.56% exceeds maximum +5%.
CPU fell 10.17%, throughput rose 6.17%, P95 fell 9.58%, WAL virtually unchanged.
OFF throughput drift -0.93%, P99 +2.14%, CPU +0.90%, WAL -0.04%.
Both ON arms show higher P99 than both OFF arms; do not treat CI success
as performance acceptance. **Verdict: do-not-promote.** Keep typed array flag OFF.
Root cause of P99 increase not established. Short 256-commit arms, synthetic
320-event requests, same shared runner/instance with separate schema-cloned
databases; sparse tail samples and asynchronous IO counters limit inference.
PG IO writes rose 95.89%, physical disk write bytes +2.42%; background
flushing/checkpoints confound attribution. No end-to-end or production claim.
Evidence from job logs and artifact metadata, raw ZIP not inspected.
No master changes or production default changes.

## P0 roadmap closure

All five planned experiments completed and documented. P0.1–P0.3 are accepted
candidates and jointly passed the 20k-per-arm ABBA (run 47463542912): +43.58%
end-to-end throughput, -24.73% WAL/workflow, -38.14% PG CPU/workflow,
-34.97% Hub CPU/workflow; all 12 gates and 88 integration executions passed.
P0.4 accepted as a large-snapshot persistence-only candidate: +15.23% commit
throughput, -20.44% PG CPU/commit, -7.98% snapshot storage. P0.5 rejected for
promotion due to tail latency. Do not add microbenchmark gains to end-to-end
throughput or change the current runtime defaults. The performance golden
candidate for further qualification is P0.1/P0.2/P0.3 ON with P0.4 (LZ4)
evaluated separately and P0.5 OFF. Remaining work is separate from the
completed P0 roadmap: representative large/small snapshot mix, routed activities,
combined failover/ambiguous commits, sustained soak and storage growth.
Preserve all experiment branches, evidence and negative results. Scheduled P0
follow-through may be disabled because all five phases are documented.
