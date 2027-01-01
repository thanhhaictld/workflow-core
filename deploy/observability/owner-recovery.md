# Owner recovery with the existing observability stack

These targets reuse `compose.yaml`, its Grafana provisioning and dashboards,
Prometheus, Tempo, Loki, PostgreSQL, migrations, monitor, application builds and
`k6-policy` workload. They use the same worktree project as `compose.ps1` and
the same `OBS_ENV_FILE` as other `obs-*` targets. There is one runtime stack.

Compose layers, in order:

1. `deploy/observability/compose.yaml`
2. `compose.matching-ha.yaml` (two Hubs and `hub-lb`)
3. `compose.matching-shards.yaml` (matching shards)
4. `compose.owner-recovery.yaml` (four-shard credit settings and test image)
5. `compose.connectivity.yaml` (default distributed gRPC, isolated worker network, mTLS and L4 ingress)

See [golden state](../../docs/runtime/golden-state.md). Historical SSE fault-test commands below require explicit `WFC_HUB_TRANSPORT=sse`, `WFC_HUB_CONNECTIVITY_MODE=owner`; the current six-scenario lifecycle gate is `distributed-connectivity-experiment.yml`.

The last file is a small overlay. It defines no duplicate PostgreSQL, load
balancer, collector, Grafana, Prometheus or storage volumes. Hubs and processors
use the existing `Dockerfile.app`; database tests use `benchmark/OwnerTests.Dockerfile`.

## Start, test and stress

Run from the repository root with Docker Compose, PowerShell 7, Python 3, .NET 10, and k6 available. The primary startup entry point uses the owner-recovery Compose stack:

```powershell
make obs-setup                        # preserve an existing .env
make ups-4                            # golden four-processor lab
# make ups-16                         # same profile, sixteen processors
make obs-config                       # inspect resolved Compose settings
make obs-ps
make obs-logs
make obs-test-4k                      # 4,000 workflows / 100 VUs + durable audit
make obs-test                         # 16,000 workflows / 200 VUs + durable audit
make obs-matcher-failover
make obs-down                         # stop containers; retain volumes
```

Other owner-recovery actions remain available directly through `scripts/owner-recovery.ps1`, for example `db-test`, `smoke-test`, `stress-test`, and `fault-test`. Use `-Processors`, `-ComposeFile`, `-EnvFile`, and other script parameters to customize them. `OBS_ENV_FILE` and `OBS_COMPOSE_FILE` overrides are supported. The Compose `golang-migrate` service applies the golden baseline before the Hub starts. The 16 processor containers each run independent 8-slot workflow and activity lanes.
The active workload supports `K6_POLICY_MODE=unordered` or `partition`. Historical keyed evidence remains available for compatibility analysis.
Run `make ups-16` after changing application code to rebuild and start
the runtime before running the test, test-4k, smoke-test or stress-test target. These
k6 targets do not rebuild or start the runtime. Run `pwsh -NoProfile -File scripts/owner-recovery.ps1 db-test`
separately for the isolated PostgreSQL suite.
Defaults are `K6_POLICY_COUNT=300`, `K6_POLICY_VUS=60`, and
`K6_POLICY_TIMEOUT_SECONDS=600`. Partition mode uses a separate routed activity type with the same admission rules. These are
synthetic 75 ms activities, not production capacity measurements.

The `make ups-16` golden preset always sets `WFC_HUB_METRICS_SAMPLER_ENABLED=false`. For an A/B with the sampler enabled, set `$env:WFC_HUB_METRICS_SAMPLER_ENABLED='true'` and start directly with `pwsh -NoProfile -File scripts/owner-recovery.ps1 up -Processors 16`, then run the same `test` or `stress-test` command. The flag defaults to `true`; `0` and case-insensitive `false` disable it, and it is read at process startup. To return to the golden disabled setting, clear the shell override with `Remove-Item Env:WFC_HUB_METRICS_SAMPLER_ENABLED` and run `make ups-16`.

The switch removes `HubMetricsSampler` entirely: no five-second database/queue
diagnostics, minute-level operations-history samples, or sampler-triggered
midnight pruning. Existing history is preserved. Sampled queue/connection series
remain absent in the restarted Hubs; previously exported values may remain visible
until stale, and operations-history charts have a sampling gap. Claim counters,
request/execution timings, process metrics, timer/recovery loops, OTEL export,
and the collector's PostgreSQL receivers remain active. Monitor requests and
collector SQL can still add database load, so this compares the Hub sampler's
cost rather than measuring a runtime with all observability disabled.

SSE workers offer one credit per free execution slot. The Hub can combine
workflow credits already queued on the same session into one claim of up to 32 tasks;
each delivery or unused-credit response still corresponds to one credit.
Activity credits are claimed individually, and draining keyed activities remain subject
to their original durable FIFO permits. Large submission
bursts can queue workflow continuations behind earlier workflow tasks, and a
previous cohort on the same stack also competes for processing capacity.

Smoke/stress runs use `k6/partition-ordering.js`, its completion thresholds and
persisted business-snapshot check, and its Prometheus remote-write output.
After k6 completes, the launcher exports the exact cohort's workflow, task,
attempt and history rows and checks every durable result/completion. Partition
cohorts must have no activity FIFO inversions or overlapping attempt intervals;
the historical keyed audit remains available for retained evidence. External
side effects still require idempotency/reconciliation.

## Grafana and ports

The base stack's existing dashboards and data sources remain provisioned:

- Grafana: `http://localhost:3001` (credentials in the same `.env`).
- Runtime dashboard: `/d/workflow-hub-otel`.
- PostgreSQL dashboard: `/d/workflow-postgresql`.
- Owner recovery and policy-load dashboard: `/d/workflow-owner-recovery`.
- Prometheus: `http://localhost:9090`.
- Workflow monitor: `http://localhost:3002`.
- Hub LB: `http://localhost:5110`; direct Hubs: `5100`/`5101`.

The added recovery dashboard uses the existing `prometheus` data source and
dashboard provider. It shows k6 policy starts, durable workflow throughput,
owner tracking, resolution failures/fallbacks, task SSE sessions/reconnects,
first successful flush and database task snapshots. Missing series remain
missing. Local owner counters are advisory observations; SQL epochs identify
authoritative ownership. Session-to-first-flush includes idle time and is not
an exact delivery or failover latency measure. The existing general dashboard
also retains panels specific to other k6 workloads; those need their workload's
metrics to display data.

Ports follow `.env`. The overlay adds optional `HUB2_PORT=5101` and
`OWNER_METRICS_PORT=9464` for direct tracing/collector scraping; PostgreSQL stays
unpublished. All exposed ports bind to loopback. For another concurrent stack,
choose distinct ports in its env file or set `OWNER_PORT_BASE` to a nonzero
value: Hub A +0, Hub B +1, LB +10, Grafana +20, monitor +21, Prometheus +30,
Tempo +40, OTLP +50 and raw metrics +89. `OWNER_PORT_BASE=0` preserves `.env`.

`OWNER_PROJECT` optionally overrides the project name. Default identity exactly
matches `compose.ps1`, so ordinary `make obs-ps` sees the same runtime. Use the
recovery targets consistently for this four-shard topology; changing an existing
namespace's shard count requires a migration. A container from a different
Compose base is rejected before the launcher acts on the project.

## Database tests, output and faults

Database tests run in `<observability-project>-owner-tests`, using the **same
base `postgres` and `migrate` service definitions**, a separate PostgreSQL
volume, and the `tests` profile service. Only that project's database/migrations
and test runner start; it has no host ports and cannot clear the runtime DB.
`WFC_TEST_PG` is always configured. Every run writes a new TRX directory; a
missing TRX, zero executed tests or failing test returns a nonzero Make exit.
`OWNER_TEST_FILTER` supports targeted tests, which must not be reported as a
full-suite pass.

Outputs default to `artifacts/owner-recovery` (`OWNER_RESULTS` overrides it).
Each invocation uses a fresh UTC/GUID in run IDs and idempotency keys, so repeated
tests perform new work. Per-cohort k6 summaries, durable row exports and
`analysis.json` are retained in its run directory. k6 also remote-writes to the
base Prometheus, which persists samples for Grafana. Historical committed
evidence is not overwritten.

Normal tests do not inject failures. Explicit fault tests retain the specialized
Python tracer: SQL owner/epoch/expiry samples, zero-credit SSE observers and both
Hub/worker/LB logs. They require the victim to own live shards, keep it stopped
through the 85-second observation window, and restore it afterward. Idle cases
submit 40 workflows; busy cases submit 120. Exact project/service/replica and
Compose-base labels are checked before any fault operation. This target can
interrupt other work you submit to this same observability stack.

```powershell
pwsh -NoProfile -File scripts/owner-recovery.ps1 fault-test
pwsh -NoProfile -File scripts/owner-recovery.ps1 fault-test -Repeat 2
pwsh -NoProfile -File scripts/owner-recovery.ps1 fault-test -Victim hub-2 -Mode busy
```

`OWNER_RECOVERY_NOTIFY=false` disables Hub listeners for a missed-hint experiment;
restore it and rerun `up` afterward. `OWNER_RECOVERY_DIAGNOSTICS=true` enables
temporary routing exception logs. Without Make, use
`pwsh -NoProfile -File scripts/owner-recovery.ps1 <task>` with the corresponding
parameters. No deployment, source-branch merge or volume-delete target is added.

The superseded standalone `workflow-owner-recovery-*` lab's containers/images
and data volumes are retained for review. Its data is not silently moved into
the base observability database. The implementation's original recovery
[design](../../docs/runtime/cadence-inspired-scaling-design.md) and
[validation](../../docs/runtime/cadence-inspired-scaling-validation.md) remain historical
evidence with their recorded identities.

## Verified against the reused stack

On 2026-11-09, `obs-owner-recovery-test` passed the configured .NET 10 Release
suite (146/146, zero skipped) and both k6 smoke cohorts (40/40 each). A keyed
stress run passed 300/300 at 60 VUs; all eight keys spanned partitions, with no
FIFO inversions, overlapping attempts or duplicate durable results/completions.
The busy Hub B fault case completed 120/120 before restart and advanced both
affected owner epochs. This is a functional observation, not a recovery SLO.

Grafana's existing runtime/PostgreSQL dashboards and the added recovery dashboard
were provisioned through the same provider. Prometheus and PostgreSQL data-source
health checks passed, all three existing Prometheus scrape targets were up,
live k6/runtime series were present, and every recovery dashboard query was
accepted. `make obs-ps` inspected the same runtime project. A resolved-model
comparison confirmed unchanged base PostgreSQL, migration, Grafana, Prometheus,
Tempo, Loki and process-exporter definitions. A foreign-base container fixture
was rejected without mutation; historical archive reanalysis remained byte-identical.

The runtime contains 500 completed workflows from these runs; the earlier
standalone lab is stopped with its data retained. Logs, TRX, per-cohort k6 JSON,
durable exports and health/provenance receipts remain under `artifacts/`.
