# Native direct continuation experiment (Phase 1)
Base: 909e62dc88c33bb7c07956563d3b136f2d726d81. No dependency on independent state ownership.

The existing activity completion transaction holds the workflow row, validates the activity lease, writes result/attempt/inbox/history, and normally inserts a ready wake task. The prototype inserts a new **already leased** native workflow task instead when the caller supplies a compatible definition/version and reserved-slot offer. It writes the normal WorkflowTaskClaimed journal event before COMMIT. The unique active native task index prevents competing completions from allocating a second continuation. If no new task can be inserted or the offer is not eligible, normal wake is used. It never steals an existing ready or leased task. No speculative ACK. Exact duplicate completion returns accepted without issuing another lease; lost ACK recovery relies on ordinary lease expiration and reclaim.

The experimental method is disabled by default and is not wired into Gateway, SSE, scheduler or processor. The benchmark simulates capacity and capability offers; **not a production admission mechanism**. No matching owner validation, real SSE-credit reservation, admission gate integration, fairness, heartbeat or uncertain-commit reconciliation yet. Do not expose or enable this method in live traffic. Existing paths remain unchanged. Next step is to integrate a real credit reservation and matching-owner authority, then test against the golden SSE stack.

## Measurement
ABBA on one PostgreSQL 17 runner, 1000 workflows per arm by default (manual input up to 16000), 16 callers. Each workflow has one seeded leased activity. Both paths complete activity, acquire a continuation, load durable runtime, and commit terminal snapshot. Control uses existing DB claim (synthetic unique hub per workflow to select the exact wake; no SSE). Direct uses fused completion and lease insert. Both use same state read and commit. Two small warmups, timing excludes fixtures and correctness probes. Report same-run throughput, latency, PG CPU, WAL, transactions, buffer hits, and direct hit rate. Synthetic workload and all-eligible direct arm are optimistic; not end-to-end throughput.

Correctness probes: stale activity epoch, replay without second grant, forced expiry and ordinary reclaim, stale continuation commit, no capacity, wrong definition version, parallel completions preserving both inbox messages, and suspension. All benchmark commits checked for workflow terminal state, task state, inbox consumption, activity attempt and both journal events. Crash is simulated by forced expiry, not process failure. Cancellation/termination and actual credit races need coverage before live integration.

## Local Make commands

From the repository root, with Docker running (Linux containers), GNU Make,
PowerShell 7 (pwsh) and the .NET 10 SDK installed:

```sh
make fast-path-test-light
make fast-path-test
make fast-path-test-16k
make fast-path-test FAST_PATH_COUNT=4000 FAST_PATH_CONCURRENCY=16
```

The light target uses 32 workflows per arm, the default 1000, and the 16k
target 16000. All targets run both correctness probes and the four ABBA arms;
the count is per arm, not concurrent callers. Override FAST_PATH_CONCURRENCY
(1–64) or FAST_PATH_RESULTS as needed. The benchmark sets its experimental
flag internally. No need to run ups-16 or change your observability .env.

The runner builds the project, starts a unique disposable PostgreSQL 17
container with an automatically assigned loopback port, applies the same
35 migrations as CI, runs the benchmark, and removes only that container
and its anonymous volumes in finally. Each run writes a unique directory
under artifacts/perf/native-direct-continuation/ with benchmark.log,
direct-continuation.json and summary.md. PostgreSQL CPU metrics require
cgroup v2 files inside the Docker Linux container, as in CI.

Equivalent PowerShell invocation without Make:

```powershell
pwsh -NoProfile -File scripts/native-direct-continuation.ps1 -Count 16000 -Concurrency 16
```

This still tests the persistence prototype only, not real processors,
matching-owner fencing, live SSE, or Grafana. No change to the runtime
feature flag or existing golden Make targets.

## Persistent observability and repeated scenarios

```sh
make fast-path-ups
make fast-path-obs-test-16k FAST_PATH_REPEAT=3 FAST_PATH_SCENARIO=concurrency16
make fast-path-obs-test-16k FAST_PATH_REPEAT=3 FAST_PATH_CONCURRENCY=32 FAST_PATH_SCENARIO=concurrency32
make fast-path-down
```

Grafana http://localhost:13001/d/workflow-fast-path (admin / local-grafana-change-this).
Prometheus http://localhost:19090; OTLP 14318; Tempo 13200. Override using
FAST_PATH_GRAFANA_PORT, FAST_PATH_PROMETHEUS_PORT, FAST_PATH_OTLP_PORT, FAST_PATH_TEMPO_PORT.
Dedicated project wfc-fast-path inherits the same telemetry backends as ups-16,
without launching Hub, processor, monitor or k6. Live traces (1% sampled workflow
roots), arm logs and metrics use service workflow-fast-path-benchmark.
Exact arm summaries are persisted in fast_path_bench.arm_result and in local
JSON/Markdown/logs under FAST_PATH_RESULTS. Select scenario and run in the
Fast-path experiment dashboard. Short runs may not have enough scrapes for
rate graphs; the exact SQL table remains available. Prometheus retention 7d.
Run scenarios sequentially; concurrent benchmarks would overlap DB stats.
Database grows between repeated runs; clean only the dedicated project with
make fast-path-clean (destructive to its history), or use a new project and
different ports for fresh data. Down preserves volumes; up restores them.
Observer CPU and SQL sampling add overhead: compare same-run arms, not the
previous unobserved throughput. This is still the persistence prototype,
not E2E offboarding or golden SSE worker execution.

## Opt-in runtime integration (experimental)

```sh
make ups-16 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true
make obs-test
```

Default false. Both Hub replicas and real processors receive the same flag.
The real processor may reserve one of its existing workflow slots when an
activity is running. Normal SSE grants and direct reservations share the same
local budget. A direct completion request is frozen across retries and sent
first to the activity grant owner. The Hub validates the live session,
registered workflow capability/version, matching owner epoch in the same
transaction, and nonblocking claim admission. Only a new native wake task is
inserted already leased; existing tasks cannot be stolen. Rejected offers
fall back to the ordinary completion path. Ambiguous ACKs retain the local
reservation until the original activity lease and reserved task are retired.
The original benchmark-only entry point is not exposed via HTTP.

This is an experimental runtime path; actual performance and fairness need
end-to-end validation. The reserved slot can reduce normal matching capacity
by one while activities run. Use Prometheus
workflow_hub_direct_continuation_outcomes_total grouped by outcome to observe
grants and fallbacks. Compare the same golden resources with the flag false.

The standard Workflow Hub Stress Test & Runtime Grafana dashboard now includes
direct grants/fallback rate, processor offer/skip rate, and direct grants as
a fraction of all activity completions. Use `make obs-test-light` first,
then `make obs-test` for the existing 16k policy workload. These are real SSE
runtime tests, unlike the isolated persistence benchmark. Use the same
OWNER_PROJECT and OWNER_PORT_BASE for each start/test pair; restart only
after all in-flight workflows finish before changing the flag. Restarting
with make ups-16 preserves PostgreSQL and telemetry volumes. Do not clean
between runs if reviewing history. The CI runtime matrix starts the exact
golden stack, checks the flags in both hubs and all processors, runs the
existing durable audit, and checks that completed direct leases exist only
when enabled.

## Durability and failover CI

The Direct continuation durability and failover workflow starts the actual
golden two-Hub, 16-processor stack for each fault window. It stops the precise
container with SIGKILL after observing a committed direct grant:
- hub-before-ack: result/inbox/continuation committed, before HTTP response.
- processor-after-ack: response accepted, before workflow body or heartbeat.

The test flag WFC_HUB_DIRECT_TEST_FAULT_WINDOW is empty by default and only
used in the dedicated CI lab. Each hook is bounded (30 seconds), one-shot per
process and runs outside database transactions. Never enable it in normal
benchmarks or production. The Python test rejects projects outside
wfc-direct-fault-*, verifies container flags, requires an actual direct grant,
and does not write SQL or shorten lease expiry. It requires the same task
to complete under a newer task epoch while the victim is still stopped,
exactly one persisted result/inbox/consumption for the target activity,
rejection of stale heartbeat and native commit, successful Hub matching
owner takeover (Hub failure only), and durable terminal business state for
the entire cohort, including a workflow submitted after restart. Artifacts
include pre/post rows, exact claim events, recovery duration and audit results.
The activity at the targeted window must not be repeated. Other activities
can be retried according to the engine's at-least-once contract.

The existing persistence CI also exercises the real fenced runtime store:
expired matching owner, incompatible version, lost ACK reservation
retirement, same-task reclaim and stale commit rejection. Its forced expiry
is separate from real crash tests. These tests do not prove exactly-once
external side effects or database HA/failover; PostgreSQL stays running.
