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
