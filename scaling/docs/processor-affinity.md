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
