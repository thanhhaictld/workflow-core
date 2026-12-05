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
