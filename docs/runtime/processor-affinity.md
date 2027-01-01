# Processor affinity — implementation foundation

This change introduces processor topology advertisement on the master branch's
multiplexed push transport. It does **not** yet enable affinity-constrained
task dispatch, authorize advertised topology, or change task scheduling.

Configure processor topology in the environment:

```sh
WFC_PROCESSOR_REGION=eastus
WFC_PROCESSOR_NODE_ID=node-01
WFC_PROCESSOR_ZONE=zone-1
```

Or in native runtime registration:

```csharp
services.AddHubWorkflowRuntime(options =>
{
    options.Topology = new HubProcessorTopology("eastus", "node-01", "zone-1");
});
```

The topology is optional, immutable for the lifetime of a session, and independent
of processor incarnation IDs. Region is required if node or zone is supplied;
identifiers are exact, ordinal, and bounded to 128 ASCII characters.
Legacy processors omit topology; their scheduling behavior is unchanged.

## Delivery plan

- P0 (this PR): shared immutable topology, optional session registration metadata,
  environment/programmatic configuration, validation, and required matching
  predicate with unit tests. No claim semantics change.
- P1: resolve region/node constraints when creating durable tasks; additive SQL
  migration; candidate discovery and hydration; fail-closed matching. No public
  enqueue contract for constrained tasks until P2 is ready.
- P2: enforce required affinity atomically in **every** lease admission path
  (candidate batch, single, constrained, compatibility/pull and any direct
  continuation), using Hub-authorized topology. Keep unqualified old processors
  ineligible and require all admitting Hub replicas to support the policy before
  accepting constrained work. Preserve FIFO and resource permits.
- P3: preferred region/node and durable fallback deadline; custom bounded labels.
- P4: PostgreSQL integration and failover CI, including no attempts/permits on
  placement failure, takeover, restart, stale leases and FIFO.
- P5: bounded topology indexes, mixed 20k workflow performance comparison,
  observability and rollout. Sticky affinity is a later enhancement.

Topology is currently self-advertised metadata, not authorization. Do not use
it as a security boundary or data residency guarantee. Before enabling required
affinity for protected execution, bind region/node/labels to authenticated
processor pools. Workflow data storage and telemetry residency remain separate.

Do not change the existing master presets or expose a feature flag that suggests
enforcement is implemented until durable admission is complete.

## P1: dormant durable placement metadata

Migration 041 introduces nullable required region/node columns. A database check
constraint rejects non-null affinity until P2 implements every authoritative
admission path. Even older Hub replicas must not lease constrained tasks before
that gate is lifted. Replay does not reinstall the guard after P2 removes it.
Apply 041 before running the updated reader. P1 exposes no constrained enqueue.

Candidate pages and exact-ID hydration carry bounded affinity metadata. Captured
push session topology flows into matching credits, not from public claim JSON.
Absent topology is ineligible for required placement; unconstrained tasks remain
eligible. Wire and managed memory budgets include placement metadata. No lease
predicates, FIFO or resource admission rules change. Topology remains untrusted
until P2 authenticates it and enforces placement across all claim routes.

## P2: atomic required placement

The golden schema includes the migration 042 lease-fence constraint and supports
the current affinity behavior on fresh installs. It atomically replaces the
P1 disabled constraint with a lease-epoch proof constraint. A required-affinity
task cannot enter the leased state without matching region/node evidence bound
to its current epoch. Older SQL claim code cannot reuse the proof from a prior
lease; its attempted update rolls back. Upgrade every Hub before enabling
submission because old batch claim queries can fail on pinned rows (safe but
not available). Existing ordinary tasks remain compatible. Disabling new
submission does not remove constraints from existing tasks.

Keep `WFC_HUB_PROCESSOR_AFFINITY_ENABLED` off until all admitting Hubs run P2.
Set it to true only after schema and binary rollout and configuring authorized
processor pools. A topology claim alone has no placement authority. Configure
`WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS` on each Hub as a JSON object mapping
each independently generated high-entropy credential's SHA-256 hex digest to
its exact topology, for example:

```json
{
  "<64-character SHA-256 hex digest>": {"region":"eastus","nodeId":"node-01","zone":"zone-1"}
}
```

Supply the corresponding secret through `WFC_PROCESSOR_TOPOLOGY_KEY` in the
processor's secret store. It is sent only in the registration header through
the existing trusted-owner transport. Use TLS in production, do not log the
header, do not reuse the shared Hub bearer token, and rotate the credential
by reconnecting sessions. This verifies a configured pool credential, not
physical location attestation or full per-tenant authorization.

Native typed activity registration can resolve a required placement from mapped
activity input (which can include workflow data):

```csharp
activity.Affinity = new HubProcessorAffinity("eastus");
activity.ResolveAffinity = input => new HubProcessorAffinity(
    "eastus", input.GetProperty("nodeId").GetString());
```

The resolver must not relax a static required constraint. Both typed and named
native activity dispatches persist the resolved placement in the same transaction
as the workflow commit. Constrained commits use protocol 2; older Hub binaries
reject the protocol rather than dropping metadata. Sequential v1 compatibility
does not support affinity and is rejected when configured together.

Standalone tasks use POST /api/hub/affinity-tasks with an explicit affinity
object. The older endpoint does not accept placement; the new endpoint is
absent on old Hubs. Affinity is part of idempotent enqueue identity.

The actual baseline's migration 034 disallows admission of residual resource
constraints; this change does not restore or weaken that removed behavior.
There is no direct continuation lease grant in the selected master baseline.
The PostgreSQL proof constraint protects any future writer that would omit
the required epoch proof. P3 will add preferred policy and bounded labels.

## P3: preferred placement, fallback and required labels

The golden schema includes the migration 043 extended placement policies. Upgrade every Hub before enabling
`WFC_HUB_EXTENDED_AFFINITY_ENABLED=true` alongside
`WFC_HUB_PROCESSOR_AFFINITY_ENABLED=true`. Extended policies use native commit
protocol 3 and standalone endpoint `POST /api/hub/affinity-tasks/v3`.
P2 does not accept protocol 3 or this endpoint. The new database check
binds extended placement evidence to the current lease epoch; old claims
cannot lease these tasks even after fallback. Old replicas may reject an
entire mixed batch, so do not enable extended submission during rolling upgrade.

```csharp
activity.Affinity = new HubProcessorAffinity
{
    PreferredRegion = "eastus",
    PreferredNodeId = "node-01",
    FallbackAfterSeconds = 30,
    RequiredLabels = new Dictionary<string, string> { ["network"] = "private" }
};
```

Processor labels are advertised via `WFC_PROCESSOR_LABELS` (JSON object,
for example `{"network":"private","pool":"backup"}`) or the
`HubProcessorTopology.Labels` property. Add the same labels to the exact
credential-bound topology configured in each Hub. Unauthorized/missing
labels cannot satisfy a hard requirement. Labels are case-sensitive and
bounded to eight pairs, 32-character keys and 64-character values, using
ASCII identifier characters. The Hub snapshots verified labels into the
session. Dynamic resolvers cannot relax static required labels.

Preference is exclusive until the durable deadline: first scheduling
time or a future NotBefore time, whichever is later, plus the configured
delay (default 30 seconds, range 0–86400). After the deadline, any hard-
eligible processor can claim; retry and failover do not reset the deadline.
Within the candidate matcher, already available compatible preferred credits
win over fallback credits when possible. There is no cluster-wide preference
reservation, and compatibility pull claims do not rank separate workers
after fallback. Required region/node and required labels never relax.

Workflow-level defaults, preferred labels, sticky placement, topology indexes,
and performance qualification are outside P3. Existing admission semantics
and partition routing are unchanged.

## P4: correctness qualification

The dedicated affinity failover workflow extends the process harness without
changing the default golden workload. See [failover-chaos-test-matrix.md](failover-chaos-test-matrix.md)
for the five required/preferred affinity process cases and the evidence checks.
The distributed-runtime suite additionally tests old owner rejection,
live-lease continuity across ownership takeover, concurrent claims,
stale heartbeat/complete/fail, and mixed-worker batch topology isolation
against real PostgreSQL. Both single and bulk native dispatch persistence
are exercised by the process matrix. These are not throughput benchmarks
or production disaster-recovery guarantees.

## P5: performance and indexing qualification

The `Hub Processor Affinity Performance` CI workflow builds both the exact
pre-affinity baseline (`489c92f19e9fc56196482eeda162dce8ec017569`, the P0
base) and the candidate. It runs a native onboarding v5 workload with four
activities, one Hub, four matching partitions, four eight-slot workflow /
activity processor processes and PostgreSQL 17. Provisioning delay is zero
to expose runtime costs. The same runtime settings, warm-up, submission
concurrency and fresh per-arm schema are used for each arm:

1. Baseline / affinity-disabled / affinity-disabled / baseline (ABBA),
   1000 completed workflows per arm.
2. Required and preferred affinity arms with all processors authenticated
   for the eligible location; only the provisioning activity is constrained.
   These measure nominal placement overhead, not intentional fallback delay.

Each arm must finish every workflow/task, with no extra attempts, and pass
the durable placement audit. Raw logs, runtime identity, wall and durable
throughput windows, workflow p95/p99, Hub/processor CPU seconds and database
counter snapshots are uploaded. The DB counters include the brief statistics
settling interval and background work; do not treat them as exact per-query
measurements. The paired median disabled/baseline regression gate requires
throughput >=80% and p95/p99 <=135%. These are provisional hosted-CI screening
budgets, not a production performance SLO; tighter budgets require controlled
runner evidence. Active affinity cost is separately reported, not hidden
in the disabled-arm ratio.

The candidate identity projection now skips extended byte accounting for
ordinary rows without placement metadata. The existing partition/deadline
candidate indexes and selected-ID primary-key admission probes remain
authoritative. Extend the existing EXPLAIN assertions to mixed required,
preferred and ordinary rows at 4k/25k backlog, with stale/fresh statistics
and generic/custom plans. No speculative topology or GIN index is installed:
such an index cannot help the existing selected-ID probe and would amplify
writes. Reconsider only if measured backlog/selectivity identifies a new
query shape that benefits from it.

The PR CI uses four processors and 1000 workflows; manual dispatch can choose
16 processors and 16000 workflows. The pinned baseline is the SSE master
commit, not the later gRPC experimental golden path. This is a single-host,
single-Hub comparison; it is not evidence of 16-processor linear scaling,
production capacity, multi-region network latency or real workload SLOs.
The P4 failover checks remain mandatory. Record actual numbers from the
benchmark artifact before declaring performance qualification complete.

### P5 measured evidence (2026-12-08)

[CI run 48095770295](https://github.com/thanhhaictld/workflow-core/actions/runs/48095770295)
built pre-affinity `489c92f` and PR #75 test merge `4590f43` (head `6ed9e18`).
The artifact `processor-affinity-performance` contains raw logs and per-arm
reports. All 6,000 measured workflows completed; no extra attempts, unfinished
tasks or invalid placements were reported.

| Mode | Workflows/s | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Baseline (median of two) | 32.37 | 29219.45 | 29811.50 |
| Affinity disabled (median of two) | 30.21 | 31743.42 | 32160.02 |
| Required | 28.95 | 32876.53 | 33285.83 |
| Preferred | 29.19 | 32624.36 | 33322.89 |

Disabled-path throughput was 6.7% lower, p95 8.6% higher and p99 7.9%
higher. The provisional CI regression screen passed, but this is not
zero overhead. The active-policy arms were sampled once each; further
controlled 16-processor/16k-workflow testing is not yet qualified.

## P6: affinity observability

The Workflow Hub runtime Grafana dashboard includes three new counters
(rate per second, grouped by a fixed outcome label):

| Prometheus counter | Outcomes |
| --- | --- |
| workflow_hub_affinity_candidate_checks_total | hard_mismatch, before_fallback, preferred_credit_available |
| workflow_hub_affinity_candidate_admissions_total | required, preferred, fallback |
| workflow_hub_affinity_topology_registrations_total | verified, unverified, rejected |

A mismatch is a candidate/credit comparison, not a distinct blocked task.
Admission observations count confirmed candidate reservations, including
confirmed uncertain outcomes; they exclude compatibility pull-only leases
and are classified from the matched candidate snapshot. Registration counts
are cumulative and are not unique processors. The ordinary path emits no
affinity matching/admission observations. No raw node, region, custom label,
tenant, credential, or workflow identifier is a metric dimension.

The authenticated `GET /api/hub/workers/affinity-diagnostics` returns
one Hub process's connected verified/unverified multiplexed session counts
and cumulative counters. The development monitor exposes this under
Operations > Workers via its existing query enablement gate and server-only
bearer token. Requests through a load balancer may reach different Hubs;
counters reset on process restart. Use Prometheus rates across instances
for fleet-level trends; missing data is not zero. No new PostgreSQL scans
are performed. A durable backlog per affinity pool is not provided.

Investigate rising hard-mismatch checks with existing candidate ready age,
credit and queue metrics. A high fallback rate can indicate unavailable
preferred capacity, but alone is not an error. Rejected topology credentials
can indicate configuration drift; verify secret provisioning and trusted
transport without logging credential values. Review P4 failover evidence
before enabling production submissions. P7 sticky placement is deliberately
deferred pending a separate design for durable ownership, expiry, and
failover semantics; it is not implied by preferred affinity.
