# L0 owner-level merged admission experiment

Base: P0 closure commit 5ca7a3d9b5300bc1594d8e762971c1ce8aad2ec2.
All work is isolated on perf/l0-owner-merged-admission. No master merge or defaults changed.

## Hypothesis

Keep independent matching ownership and candidate discovery, but use one serialized
admission executor per Hub process to collect reservations from up to four locally
owned partitions in the SAME business Hub. Cap at 32 tasks, rotate partition order
between passes, take one per partition per round and redistribute spare capacity.
No deliberate batch-fill waiting, no new unbounded buffer, no cross-owner or
cross-business-Hub merging, and no constrained-task admission changes.
The existing claim gate continues to reserve pool capacity for non-claim traffic.
One executor per process is the initial isolation experiment, not a claim that
two or more concurrent merged transactions are safe or faster.

WFC_HUB_CANDIDATE_MERGE_PARTITIONS defaults false and requires cross-worker
batching ON and concurrent admission OFF. Single-partition batches retain
the existing SQL and fence protocol. Multi-partition batches validate each
captured generation under ordered SHARE owner locks, use per-item partition
and epoch checks, preserve capability/version/native-status/constraint checks,
write attempts/history atomically and recheck all owner generations before
commit. One invalid owner rolls back the whole transaction; only that
partition is invalidated, healthy reservations are deferred for retry.
Use 250ms transaction-local lock_timeout in merged path; precommit lock timeout
defers without leasing. It is not a total transaction deadline. Unknown commit
outcomes retain tentative leases and use existing reconciliation; never deliver
uncertain assignments as confirmed. No change to task execution lease semantics.
A multi-partition transaction has larger rollback and renewal-lock blast radius;
test under skew and failover before promotion.

## Predeclared benchmark

Six 20,000-workflow cohorts: 4-partition reference, 16 partitions merged OFF,
16 ON, 16 ON, 16 OFF, 4-partition reference. Fresh isolated PG volumes each,
same runner, 2 Hubs, 16 processors x 8 slots, 200 VUs, 40 warmup, pool 12,
P0.1/P0.2/P0.3 ON; B/C OFF, P0.4 PGLZ/default and P0.5 OFF, backpressure OFF,
concurrent admission OFF; claim gate unchanged. First compare 4 vs 16 OFF as
directional partition scaling, then 16 OFF/ON/ON/OFF for causal merge screening.
Run existing native/candidate correctness suite and new multi-partition
fencing/worker routing/partial owner loss/ambiguous commit tests before load.

Require exact 20k successful workflows, 80k native tasks, 420k history events,
all final snapshots valid, no extra attempts or duplicate terminal records,
compact receipts. Confirm merged SQL actually executed in both ON arms and
never in OFF/reference. Report throughput, p95/p99, SQL/commits/WAL/CPU per WF,
batch fill, queue-to-claim journal proxy, per-partition completion p99; preserve
Prometheus metric snapshots for review. Gate >=10% fewer admission calls/WF;
throughput, workflow and queue p95/p99, PG/Hub CPU, total SQL, commits, WAL
non-regression within 5%; worst partition completion p99 regression <=10%;
OFF drift <=20% for throughput, workflow tails, SQL, admission calls,
commits and WAL. All correctness gates mandatory. Negative/inconclusive
is valid, not a CI failure.

Limitations: balanced synthetic workload, shared runner, no routed activities;
queue latency measured from task eligibility to durable claim journal timestamp
(not precise task visibility/delivery time); existing metrics sampled, no
guaranteed per-partition starvation bound. Further hot/cold skew, simultaneous
takeover and ambiguous commit, SSE disconnect/recovery, pool wait, owner renewal
and sparse workload experiments needed. No production qualification.

## CI attempt 1 — compilation failure

[Run 47482049844](https://github.com/thanhhaictld/workflow-core/actions/runs/47482049844),
commit c46ab048490645c5efbd5c612de43df795092d27, failed before tests at
HubMatchingPartitionLeaseStore.cs:70 (CS8999, raw string closing delimiter
indentation). Benchmark skipped; no performance evidence.
Syntax-only fix 5eff656a5c19e1249c3c8a3c0ed5ff43cbc7452a.
Expanded branch-scoped trigger paths to relevant experiment source/tests.
Replacement [run 47484566058](https://github.com/thanhhaictld/workflow-core/actions/runs/47484566058),
commit 8ddd1d71538d761419ebd19b81447ca0e776a3a9, queued at verification.
No correctness or acceptance gates relaxed.

## CI attempt 2 — test fixture validation failure

[Run 47484566058](https://github.com/thanhhaictld/workflow-core/actions/runs/47484566058),
commit 8ddd1d71538d761419ebd19b81447ca0e776a3a9: build passed; 44 of 45
integration tests passed, new merged test failed before admission at
AcquireOrReadAsync. Fixture used a two-minute owner lease; existing Validate
requires duration >0 and <=60 seconds. Corrected both fixtures to 60 seconds
in b778e6ea8f9a8a7503d4ef32f5de0f60e6b8c201; no runtime validation or gates changed.
Replacement [run 47489517229](https://github.com/thanhhaictld/workflow-core/actions/runs/47489517229)
confirmed in progress. No performance evidence from attempts 1 or 2.

## CI attempt 3 — completed 2026-12-05

[Run 47489517229](https://github.com/thanhhaictld/workflow-core/actions/runs/47489517229),
exact commit `b778e6ea8f9a8a7503d4ef32f5de0f60e6b8c201`.
[Artifact 15921785650](https://github.com/thanhhaictld/workflow-core/actions/runs/47489517229/artifacts/15921785650).
Both jobs succeeded, 45/45 integration tests in each P0 mode (90 executions,
zero failed/skipped). All six cohorts completed 20,000 workflows each.
Total 120,000 workflows, 480,000 native tasks and 2,520,000 history events;
zero extra attempts, failed workflows, invalid snapshots, task/history count
mismatches or duplicate terminal events. All compact receipt audits passed.
Merged SQL exposure verified in ON only. Evidence from CI job logs and
artifact metadata; raw artifact ZIP and Prometheus series not inspected.

| Arm | Partitions | Merge | Elapsed s | WF/s | P95 ms | P99 ms |
|---|---:|---|---:|---:|---:|---:|
| ref1 | 4 | OFF | 301.3130 | 66.3762 | 254425.360 | 259776.523 |
| off1 | 16 | OFF | 316.8631 | 63.1187 | 265615.119 | 270532.209 |
| on1 | 16 | ON | 318.0482 | 62.8836 | 250440.281 | 259407.671 |
| on2 | 16 | ON | 311.7113 | 64.1619 | 251406.993 | 257858.829 |
| off2 | 16 | OFF | 326.0221 | 61.3455 | 266270.106 | 271724.044 |
| ref2 | 4 | OFF | 302.8515 | 66.0390 | 255910.879 | 260587.905 |

### CI benchmark report

| Metric | OFF mean | ON mean | Change | OFF drift |
|---|---:|---:|---:|---:|
| throughputWorkflowsPerSec | 62.232 | 63.523 | +2.07% | -2.81% |
| workflowP95Ms | 265,942.613 | 250,923.637 | -5.65% | +0.25% |
| workflowP99Ms | 271,128.126 | 258,633.250 | -4.61% | +0.44% |
| clusterWalBytesPerWorkflow | 35,739.801 | 35,542.310 | -0.55% | +0.02% |
| completionWalBytesPerWorkflow | 2,226.299 | 2,214.019 | -0.55% | -0.39% |
| admissionWalBytesPerWorkflow | 4,570.324 | 4,566.116 | -0.09% | -0.19% |
| sqlCallsPerWorkflow | 81.773 | 80.725 | -1.28% | -0.09% |
| pgCpuMsPerWorkflow | 18.958 | 18.380 | -3.05% | +1.24% |
| hubCpuMsPerWorkflow | 16.387 | 16.031 | -2.17% | +1.12% |
| storedReceiptBytesPerTask | 168.000 | 168.000 | +0.00% | +0.00% |
| subscriptionDeleteCallsPerWorkflow | 1.000 | 1.000 | +0.00% | +0.00% |
| subscriptionMatchCallsPerWorkflow | 0.000 | 0.000 | n/a | n/a |
| subscriptionSqlCallsPerWorkflow | 1.000 | 1.000 | +0.00% | +0.00% |
| admissionCallsPerWorkflow | 0.474 | 0.250 | -47.27% | -3.29% |
| admissionRowsPerCall | 8.447 | 16.016 | +89.60% | +3.40% |
| dbCommitsPerWorkflow | 31.189 | 31.056 | -0.42% | +0.05% |
| admissionExecMsPerWorkflow | 3.936 | 2.969 | -24.57% | +3.22% |
| durableHistoryEvents | 420,000.000 | 420,000.000 | +0.00% | +0.00% |
| completedTasks | 80,000.000 | 80,000.000 | +0.00% | +0.00% |
| mergedCallsPerWorkflow | 0.000 | 0.202 | n/a | n/a |
| worstPartitionP99Ms | 278,472.805 | 266,639.436 | -4.25% | +2.92% |
| queueP95Ms | 71,287.579 | 67,755.443 | -4.95% | -0.20% |
| queueP99Ms | 73,031.066 | 69,476.292 | -4.87% | +0.85% |

4-partition reference vs 16-partition OFF

| Metric | 4 partition mean | 16 partition OFF | Change |
|---|---:|---:|---:|
| throughputWorkflowsPerSec | 66.208 | 62.232 | -6.00% |
| workflowP95Ms | 255,168.119 | 265,942.613 | +4.22% |
| workflowP99Ms | 260,182.214 | 271,128.126 | +4.21% |
| clusterWalBytesPerWorkflow | 35,719.517 | 35,739.801 | +0.06% |
| completionWalBytesPerWorkflow | 2,215.291 | 2,226.299 | +0.50% |
| admissionWalBytesPerWorkflow | 4,644.751 | 4,570.324 | -1.60% |
| sqlCallsPerWorkflow | 79.630 | 81.773 | +2.69% |
| pgCpuMsPerWorkflow | 18.223 | 18.958 | +4.03% |
| hubCpuMsPerWorkflow | 15.538 | 16.387 | +5.46% |
| storedReceiptBytesPerTask | 168.000 | 168.000 | +0.00% |
| subscriptionDeleteCallsPerWorkflow | 1.000 | 1.000 | +0.00% |
| subscriptionMatchCallsPerWorkflow | 0.000 | 0.000 | n/a |
| subscriptionSqlCallsPerWorkflow | 1.000 | 1.000 | +0.00% |
| admissionCallsPerWorkflow | 0.207 | 0.474 | +128.94% |
| admissionRowsPerCall | 19.334 | 8.447 | -56.31% |
| dbCommitsPerWorkflow | 26.958 | 31.189 | +15.69% |
| admissionExecMsPerWorkflow | 4.025 | 3.936 | -2.20% |
| durableHistoryEvents | 420,000.000 | 420,000.000 | +0.00% |
| completedTasks | 80,000.000 | 80,000.000 | +0.00% |
| mergedCallsPerWorkflow | 0.000 | 0.000 | n/a |
| worstPartitionP99Ms | 263,833.382 | 278,472.805 | +5.55% |
| queueP95Ms | 75,759.615 | 71,287.579 | -5.90% |
| queueP99Ms | 80,180.930 | 73,031.066 | -8.92% |

Verdict: **candidate-for-further-validation**

- stableOffControls: True
- admissionCallsReductionAtLeast10Percent: True
- databaseCommitsRegressionAtMost5Percent: True
- clusterWalRegressionAtMost5Percent: True
- receiptPayloadPresent: True
- worstPartitionP99RegressionAtMost10Percent: True
- totalSqlCallsRegressionAtMost5Percent: True
- pgCpuRegressionAtMost5Percent: True
- hubCpuRegressionAtMost5Percent: True
- latencyRegressionAtMost5Percent: True
- throughputRegressionAtMost5Percent: True
- sameDurableWorkCounts: True

Shared runner; six 20,000-workflow cohorts; no routed activities or external effects. SQL families are heuristic; admission rows/call is a proxy, database commits include background traffic. Correctness suite does not prove combined crash/lost-response failover. CPU and WAL windows differ.
Runtime defaults stay OFF.

All 12 gates passed; verdict **candidate-for-further-validation** at fixed 16
partitions. Merged admission reduces admission SQL calls/WF 47.27%, increases
rows/call 89.60% and reduces admission execution time/WF 24.57%. Overall
throughput +2.07% is smaller than absolute OFF control drift 2.81%; not a
convincing throughput gain. Total SQL -1.28%, commits -0.42%, CPU PG -3.05%,
Hub -2.17%, WAL -0.55%, workflow p95/p99 -5.65%/-4.61%, queue-to-claim
p95/p99 -4.95%/-4.87%. Worst partition p99 -4.25% is a balanced-workload
fairness proxy only. No bound on hot/cold starvation or ownership renewal
under failover established. Integration test exercises store-level
fencing/routing and ambiguous commit, not combined SSE recovery/takeover.

4-partition reference is still fastest: 66.208 WF/s vs 62.232 at 16 OFF
and 63.523 at 16 ON (-4.06% versus 4). Increasing partitions alone fragmented
admission fill (19.334 to 8.447 rows/call), increasing admission SQL
128.94% and commits 15.69%. Merging recovers much of lost fill but does not
beat the 4-partition reference for throughput, CPU or total commits.
16 ON has slightly better workflow p95/p99 and task queue-to-claim p99
than 4 OFF; not evidence of a universal capacity gain.
Do not compare the 66.208 WF/s reference directly to the previous 49.327 WF/s
P0 run as causal improvement: separate shared runners. Retain four-partition
P0.1-P0.3 configuration as throughput golden candidate, leave merge OFF by
default. Suggested next isolated experiment: tune 4/8/16 matching partitions
with fixed admission budget; test 8 merged and 4 merged, quantify sparse and
skewed demand, then measure concurrency 1 versus 2 only if admission is
still limiting. Review pool waits, owner fence/renewal duration, native commit
latency, per-partition age and completion progress. No new runtime changes
or production defaults.
