# Abrupt Hub and worker failure scenarios

This document records what the `hub-matching-failover-suite.ps1` integration runner tests. Each scenario runs against its own cloned PostgreSQL schema, unique test workflow run, and nginx proxy. It uses the primary partition-owned candidate matcher, multiplexed SSE push, and PostgreSQL-fenced leases. The suite is exercised by `.github/workflows/workflow-hub-candidate-sse-failover.yml`.

## Automated scenarios

| Scenario | Fault injected | Required evidence |
| --- | --- | --- |
| `before-claim` | Hard-kill Hub A before workflows are submitted | Hub B acquires the owner epoch; worker reconnects; both workflows finish |
| `after-claim` | Delay SSE transmission and hard-kill Hub A after a durable task lease is committed | Lost delivery is recovered via lease expiry; owner takeover and completion are durable |
| `during-execution` | Hard-kill Hub A while the surviving worker executes an activity | Worker reconnects to Hub B; running work is completed without bypassing the task fence |
| `worker-before-claim` | Hard-kill an idle worker with no graceful drain; start a stateless replacement with new empty scratch storage | Replacement reconnects to the original Hub and executes both newly submitted workflows |
| `worker-during-execution` | Hard-kill the worker after a `provision-tenant` activity begins; start a stateless replacement with new empty scratch storage | Orphaned lease expires; replacement claims remaining work; both workflows complete |

The worker cases hard-kill the old worker and launch a **new stateless incarnation on separate empty scratch storage**, without a persisted grant journal or reused processor identity. The Hub expires old session credits and PostgreSQL leases govern recovery. The `worker-during-execution` scenario requires an actual task lease retry. Each test checks durable task completion, no duplicate same-epoch execution starts, no duplicate *observed* side-effect dispatch keys in the sample, a bounded candidate reservation count, and rejection of a stale heartbeat when an old lease was captured. Hub takeover tests also record owner-takeover and SSE-reconnect intervals.

The test sends two onboarding v5 workflows, with three sample activity executions per workflow. It is a **correctness smoke test**, not a sustained-load or disaster-recovery benchmark. Its sample side-effect log is not an independent external-service exactly-once guarantee.

## Run

After building the Release scaling solution and preparing the local PostgreSQL schema (see `scaling/observability/README.md`):

```powershell
pwsh -NoProfile -File scaling/benchmarks/hub-matching-failover-suite.ps1
```

Or run one scenario:

```powershell
pwsh -NoProfile -File scaling/benchmarks/hub-push-failover.ps1 -Scenario worker-during-execution
```

Each scenario writes an event timeline, old task lease, owner observations, side-effect counts, and outcome JSON to `scaling/benchmarks/results/push-local/failover-suite/`. CI uploads these artifacts.

## Not yet covered

- Simultaneous Hub and worker hard-kill under live workload.
- SIGTERM with a shortened Kubernetes termination grace period, preStop hooks, or an eviction with partial drain.
- Real multi-node Kubernetes eviction/rescheduling (this harness simulates a new pod filesystem without shared storage).
- Network partitions where a process is alive but separated from PostgreSQL or peer Hubs.
- Sustained chaos at 16+ processors, multi-Hub owner churn, and measured recovery p95/p99.
- Real external activity side effects in the window after effect execution and before durable completion; idempotency must be exercised against a downstream service.

Do not interpret a passing suite as proof of exactly-once side effects or a production recovery-time objective.

## Processor affinity (P4)

The dedicated **Hub Processor Affinity Failover** workflow runs the same isolated
real Hub/processor/SSE harness with opt-in native activity placement. Matrix cases:

| Scenario | Mode | Fault | Native activity insertion |
| --- | --- | --- | --- |
| during-execution | required | Hub hard kill | single |
| during-execution | required | Hub SIGTERM | bulk |
| worker-during-execution | required | worker hard kill | single |
| worker-during-execution | required | worker SIGTERM | bulk |
| worker-during-execution | preferred | worker hard kill, different region/node | bulk |

The provision activity alone is pinned to eastus/node-01 and the authenticated
network=private label (preferred mode has a 30s fallback). In the preferred
case the replacement is westus/node-02, uses an independent pool credential,
and must claim at least one provision task at a new lease epoch after the
persisted deadline. Both provision tasks must finish with valid durable proof,
the original fallback deadline must survive recovery, and stale heartbeat,
side-effect and reservation assertions remain in force. Stale completion and
failure reports are checked separately in the database tests. Linux
SIGTERM cases require normal exit, not a forced kill after a timeout.

Run one case after building the scaling solution and migrating PostgreSQL:

```powershell
pwsh -NoProfile -File scaling/benchmarks/hub-push-failover.ps1 -Scenario worker-during-execution -Affinity preferred -BulkNativeActivities
```

This is process-level fault injection, not a Kubernetes eviction or real
cross-region network partition test. PostgreSQL tests separately assert
competing claims, old owner rejection, required-placement unavailability,
and stale completion/heartbeat fencing. A passing sample is not evidence
of exactly-once external side effects or production recovery objectives.
