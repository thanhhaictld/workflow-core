# Independent workflow-state ownership — isolated experiment

Base: master 909e62dc88c33bb7c07956563d3b136f2d726d81. No changes to default Gateway endpoints, scheduler, task admission, processor contracts, or normal migrations.

## Hypothesis

Independent History-like shard fencing can be introduced without changing the snapshot model. Its extra transaction-level shared lock has a cost, not an inherent throughput benefit. Measure it before implementing routing, caches or separate hosts.

64 fixed logical shards across hubs, SHA-256 of hub + separator + workflow ID, two simulated owner incarnations. Owner admission uses a shared row lock held in the same transaction as the existing workflow and task fences; takeover increments epoch and waits behind admitted transactions. Existing revision/lease/receipt validation remains authoritative. Parallel distinct workflows on the same shard may commit concurrently.

## Experiment

GitHub Actions runs four arms control/owned/owned/control on the same PostgreSQL 17 runner. Each arm performs 1000 real native phase-A snapshot commits in one Hub with 16 concurrent callers. Fixture creation, owner acquisition and correctness probes are outside timing; state-fence query is inside timing. Compare throughput, p50/p95/p99, PostgreSQL CPU where available, WAL bytes, and block reads/hits. Check all durable commits and existing fixture invariants. Owned arm tests live exclusion, wrong shard, wrong epoch, expiry, takeover and replay under a new owner.

The migration is experiment-only. Use a disposable database: the benchmark truncates only the experimental ownership table when entering the owned arm.

## Limits / next gate

Not a production implementation: no Gateway routing, no enforcement on direct legacy path, no owner renewal loop, no actual multi-host state placement, no activity completion/event/timer ownership changes. Forced expiry is not a full process crash test. PostgreSQL remains shared and this tests commit admission overhead only, not E2E workflow throughput. Do not merge as a production ownership switch. Results must come from CI; no estimated speedup. If overhead is acceptable, add state-owner routing and transactional coverage of other mutations, then compare equal-resource end-to-end runs and kill an owner during load. Never bypass existing task/revision fences.

Suggested gate: zero correctness violations; report both arm results, and investigate >5% throughput regression or >10% p95 regression before expanding scope. Thresholds are proposed, not production SLAs.

## 16k scale regression follow-up

Run the identical phase-A ABBA design with 16,000 distinct workflow snapshots per arm (64,000 measured commits total), 16 concurrent callers, 64 state shards, and two simulated owner identities. The cap is raised only for the state-ownership phase-A benchmark. Keep the original 1k run as historical evidence ([CI run 47375973417](https://github.com/thanhhaictld/workflow-core/actions/runs/47375973417)); compare against the same-run 16k control, not across runner allocations. The summary explicitly reports the original throughput and p95 investigation thresholds. No application runtime changes. The measured path is native snapshot commit admission, not full workflow execution or 16k simultaneous callers.


## Measured 16k results — 2026-12-05

[Successful CI run 47463188668](https://github.com/thanhhaictld/workflow-core/actions/runs/47463188668), benchmark commit 49d74d8779b588da2efeab5b79c9b4d509c35dc5. PostgreSQL 17, 16 callers, 64 shards, two simulated owners. All four arms verified 16,000 durable native snapshot commits each.

| Arm | Commits/s | P50 ms | P95 ms | P99 ms | PG CPU ms/commit | WAL B/commit | PG observed commits | Block hits | Block reads |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A1 control | 772.424 | 20.044 | 30.824 | 37.291 | 2.878 | 1410.028 | 32034 | 1582320 | 82 |
| B1 owned | 725.234 | 21.307 | 32.984 | 40.837 | 3.044 | 1457.559 | 32009 | 1609927 | 0 |
| B2 owned | 724.614 | 21.430 | 32.630 | 39.564 | 3.124 | 1532.692 | 32021 | 1702989 | 0 |
| A2 control | 777.098 | 19.952 | 30.012 | 36.440 | 2.873 | 1389.698 | 32008 | 1664238 | 2 |

| Metric | Control mean | Owned mean | Change |
|---|---:|---:|---:|
| Throughput | 774.761 | 724.924 | -6.4% |
| P50 ms | 19.998 | 21.368 | +6.9% |
| P95 ms | 30.418 | 32.807 | +7.9% |
| P99 ms | 36.865 | 40.201 | +9.0% |
| PG CPU ms/commit | 2.876 | 3.084 | +7.3% |
| WAL bytes/commit | 1399.863 | 1495.126 | +6.8% |
| PG observed commits | 32021 | 32015 | -0.019% |
| Block hits | 1623279 | 1656458 | +2.0% |
| Block reads | 42 | 0 | -100% |

Correctness PASS: 64,000/64,000 measured commits; both owned arms passed live exclusion, wrong shard/epoch rejection, expiry, takeover and exact replay. Throughput gate (-5%): INVESTIGATE; P95 gate (+10%): PASS. CI success does not mean the throughput threshold passed. The throughput loss is consistent across both owned arms. The earlier 1k result (-0.4% throughput) is historical only, not a matched cross-run comparison. The extra transaction-level fence is a plausible contributor, not an isolated causal measurement. Investigate fence SQL round-trip/lock cost and repeat on fresh or counterbalanced databases before expanding scope; cumulative fixtures and cache effects may influence measurements. Do not weaken transactional fencing. No network routing, actual separate owner processes, crash-under-load, or end-to-end workflow execution measured. No production merge recommended on this evidence alone.
