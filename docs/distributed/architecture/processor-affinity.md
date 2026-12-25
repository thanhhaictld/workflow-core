# Processor affinity

Processor affinity controls **where an activity may execute**, independently of which Hub owns the matching partition. Use it for data locality, access to private networks or node-local resources, and preferred regional execution with controlled fallback.

Try both policies and inspect the resulting leases in the [processor affinity lab](../tutorials/processor-affinity.md).

!!! important "Runtime compatibility"
    This feature is implemented on `master` (P0–P6), using the multiplexed SSE runtime. The separate [golden gRPC/direct-continuation branch](../index.md) does not yet contain these affinity contracts. Do not assume its transport or direct-lease path enforces affinity. Use the master implementation for the examples and qualification below.

## Choose a placement policy

| Policy | Behavior | Example |
| --- | --- | --- |
| No affinity | Any capable, otherwise eligible processor | Stateless activity |
| Required region | Only verified processors in that region | Data residency |
| Required node | Only the verified node within its region | Node-local disk or agent |
| Required labels | All specified labels must match | Private network or specialized pool |
| Preferred region/node | Prefer that location; other hard-eligible processors may execute after a durable deadline | Reduce cross-region traffic |

A node ID is region-scoped. Region, node, zone and label comparisons are case-sensitive. Zone is registration metadata, not a dedicated placement predicate; use a required label for an equivalent policy. Required constraints combine with AND and are never relaxed. Affinity is not partition routing, business FIFO, a concurrency limit, or sticky workflow ownership.

## How matching and durable admission work

```mermaid
flowchart TD
    A[Native activity dispatch] --> B[Persist task policy and fallback deadline]
    T[Processor registration] --> V[Verify credential and exact topology]
    V --> C[Topology-bound processor credit]
    B --> M[Partition owner discovers candidate]
    C --> M
    M --> H{Hard constraints match?}
    H -->|No| W[Keep task pending]
    H -->|Yes| P{Preferred location or deadline reached?}
    P -->|No| W
    P -->|Yes| D[PostgreSQL fenced lease admission]
    D -->|Rejected| W
    D -->|Committed| E[Deliver assignment to processor]
```

The owner uses bounded candidate discovery and hydration to filter credits before admission. PostgreSQL is authoritative: each active claim path rechecks policy and binds the placement proof to the newly granted task lease epoch. A stale owner, incompatible processor or old claim implementation cannot grant a constrained lease without the current proof. Notification loss and owner takeover use the existing reconciliation path. Ordinary tasks remain eligible without topology.

A preferred policy starts exclusively at the preferred location. The fallback deadline is calculated once from initial scheduling time or future NotBefore, whichever is later, plus the configured delay. After the deadline, a non-preferred worker may claim only if all hard constraints still match. Retry and owner failover do not reset the deadline. Available compatible preferred credits get best-effort priority inside the matching partition; this is not a global priority queue. Compatibility pull does not coordinate preference across separate workers.

## Configure activities in C#

Add affinity to the activity registration options in the native fluent runtime. The following uses the existing onboarding sample's activity and input/output mappings:

```csharp
using WorkflowCore.Hub;

// Within the existing HubRuntimeRegistrationBuilder chain:
.AddActivity<ProvisionTenantV4>("onboarding", "provision-tenant", 4, activity =>
{
    activity.Input(s => s.TenantId)
            .Output(s => s.Provisioned)
            .Output(s => s.WorkspaceId);

    activity.Affinity = new HubProcessorAffinity(
        RequiredRegion: "eastus",
        RequiredNodeId: "node-01");
})
```

For a private network requirement with a preferred region/node and a 30-second fallback, replace the policy assignment:

```csharp
activity.Affinity = new HubProcessorAffinity
{
    PreferredRegion = "eastus",
    PreferredNodeId = "node-01",
    FallbackAfterSeconds = 30,
    RequiredLabels = new Dictionary<string, string>
    {
        ["network"] = "private"
    }
};
```

A processor in another region with `network=private` can take this task after the deadline. One with `network=public` cannot take it at any time. The fallback delay defaults to 30 seconds (allowed 0–86400); zero makes other hard-eligible workers eligible immediately.

### Resolve policy from mapped input

Use `ResolveAffinity` when placement depends on the activity's mapped input. For an activity mapping a `nodeId` property into its input JSON:

```csharp
activity.Affinity = new HubProcessorAffinity("eastus");
activity.ResolveAffinity = input =>
    new HubProcessorAffinity("eastus",
        input.GetProperty("nodeId").GetString());
```

Use the actual serialized property names and validate your input. A resolver cannot weaken static required region/node or required labels; a null resolver result uses the static policy. Keep the resolver deterministic and free of external side effects. Both typed and named native dispatches persist the policy alongside the workflow commit. Sequential v1 compatibility does not support affinity. Workflow-level defaults and sticky affinity are not implemented.

## Configure and authenticate processors

Set processor environment variables (example values):

```bash
export WFC_PROCESSOR_REGION=eastus
export WFC_PROCESSOR_NODE_ID=node-01
export WFC_PROCESSOR_ZONE=zone-1
export WFC_PROCESSOR_LABELS='{"network":"private","pool":"backup"}'
# WFC_PROCESSOR_TOPOLOGY_KEY: inject from your secret store.
```

Identifiers contain 1–128 ASCII letters, digits, hyphens, underscores or periods. A node, zone or nonempty label set requires a region. At most eight label pairs are supported, with keys up to 32 characters and values up to 64 characters.

Every admitting Hub must configure `WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS` as a JSON map of SHA-256 hex digests of independently generated high-entropy secrets to exact authorized topologies. Example shape (replace the placeholder with a real 64-character digest):

```json
{
  "<SHA-256 hex digest>": {
    "region": "eastus",
    "nodeId": "node-01",
    "zone": "zone-1",
    "labels": {"network": "private", "pool": "backup"}
  }
}
```

The processor presents the corresponding secret via its registration header. The Hub verifies the digest and exact advertised topology and snapshots the authorized labels into the session. The shared Hub bearer token alone grants no placement privileges. Missing credentials leave the session unverified; an incorrect credential or mismatched topology is rejected. Unverified workers remain eligible for ordinary work and for preference-only work after fallback if there is no hard placement constraint.

Use TLS, distinct pool credentials, consistent configuration on every Hub, and secret injection rather than committed plaintext. Rotate credentials by reconnecting sessions. Credential binding authenticates a configured pool, not the processor's physical location or tenant-specific authorization.

## Database rollout and API compatibility

1. Apply migrations `041_hub_processor_affinity.sql`, `042_hub_affinity_lease_fence.sql` and `043_hub_extended_affinity.sql` in order (after earlier schema migrations). 041 introduces dormant metadata; 042 and 043 add epoch-bound proof constraints.
2. Upgrade every admitting Hub and relevant workflow processor before enabling new constrained submissions. Configure verified processor pools and validate registration.
3. Enable required placement with `WFC_HUB_PROCESSOR_AFFINITY_ENABLED=true` on Hubs. Also enable `WFC_HUB_EXTENDED_AFFINITY_ENABLED=true` for preference or required labels.
4. Submit a small constrained workload, verify the persisted lease evidence and test a processor/Hub failure before enabling broader workloads.

Both submission flags default to off. Disabling them prevents new constrained submissions; existing constraints continue to be enforced. Older binaries can reject entire mixed batches if they encounter tasks for which they cannot produce placement proof, so a mixed-version rollout is safe against misplaced leases but not guaranteed available. Do not downgrade binaries while constrained work is outstanding.

| Policy | Native commit protocol | Standalone submission endpoint |
| --- | --- | --- |
| Ordinary | 1 | Existing task API |
| Required region/node | 2 | `POST /api/hub/affinity-tasks` |
| Preferred placement or required labels | 3 | `POST /api/hub/affinity-tasks/v3` |

Native processors select the commit protocol automatically. For standalone tasks, use the versioned endpoint, not the ordinary task API which does not accept placement. Example authenticated request body for a registered activity:

```json
{
  "hubId": "onboarding",
  "taskType": "provision-tenant",
  "version": 4,
  "payload": {"tenantId": "tenant-example"},
  "idempotencyKey": "provision-example-01",
  "affinity": {
    "preferredRegion": "eastus",
    "preferredNodeId": "node-01",
    "fallbackAfterSeconds": 30,
    "requiredLabels": {"network": "private"}
  }
}
```

Use `POST /api/hub/affinity-tasks/v3` with the normal Hub authorization header and JSON content type. The payload must follow the actual registered handler's contract; this illustrates the placement envelope, not a complete workflow execution. Placement participates in standalone enqueue idempotency. Older servers reject unknown protocol versions or routes instead of silently ignoring new policy fields.

## Failure and recovery

| Condition | Expected behavior |
| --- | --- |
| Required node unavailable | Work waits for an eligible processor; no automatic relaxation |
| Preferred node unavailable | Other hard-eligible processors can claim after the original deadline |
| Hub owner crashes or shuts down | Another owner reconciles candidates; the active task lease remains independently fenced |
| Processor crashes or shuts down | Reclaim according to durable lease/retry rules and current placement |
| Old epoch heartbeat/completion | Rejected after a new lease is granted |
| Wrong topology or missing required labels | Cannot obtain a constrained lease |

External activity effects remain at least once; use downstream idempotency. See the [general failover concepts](../operations/failover.md) and [affinity-specific process tests](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/failover-chaos-test-matrix.md). The affinity matrix tests Hub and processor hard kill/SIGTERM and different-node fallback against real PostgreSQL on one CI host, not cross-region network partitions.

## Monitor placement

Open the Workflow Hub runtime Grafana dashboard or the development monitor's **Operations → Workers** affinity card.

| Prometheus counter | Outcome values |
| --- | --- |
| `workflow_hub_affinity_candidate_checks_total` | hard_mismatch, before_fallback, preferred_credit_available |
| `workflow_hub_affinity_candidate_admissions_total` | required, preferred, fallback |
| `workflow_hub_affinity_topology_registrations_total` | verified, unverified, rejected |

Example fleet-level candidate admission rate:

```promql
sum by (outcome) (
  rate(workflow_hub_affinity_candidate_admissions_total[5m])
)
```

Checks count comparisons, not distinct blocked tasks. Admissions count confirmed candidate leases, not compatibility pull-only claims. Registration counts are events, not unique processors. The authenticated `GET /api/hub/workers/affinity-diagnostics` exposes connected verified/unverified multiplexed sessions and cumulative counters for **one Hub process**. Counters reset on restart; use fleet-level rates in Grafana. No raw node IDs, region names, label values or credentials are metric dimensions. There is no durable per-pool backlog gauge.

Investigate rising hard mismatches alongside existing ready-age and credit metrics. Check rejected registration events for configuration drift, without logging secrets. A high fallback rate may indicate preferred capacity loss, but it is not automatically an error.

## Measured performance and qualification

The following are historical paired CI results for the SSE implementation, not the gRPC golden benchmark. Each arm completed 1,000 workflows, with one Hub, four processors, four matching partitions and PostgreSQL 17. Baseline and disabled modes use the median of two ABBA arms; active modes use one arm each.

| Mode | P5 workflows/s | P6 workflows/s |
| --- | ---: | ---: |
| Pre-affinity baseline | 32.37 | 18.47 |
| Affinity disabled | 30.21 | 17.21 |
| Required affinity | 28.95 | 17.29 |
| Preferred affinity | 29.19 | 17.20 |

Both runs completed 6,000 measured workflows with zero extra attempts and invalid placements. Both passed the provisional disabled-path screening gate (at least 80% baseline throughput; p95 and p99 at most 135% baseline). Disabled-path throughput was about 7% lower in both comparisons. Absolute throughput differs by CI runner; do not compare the columns as a before/after telemetry experiment. Sixteen-processor/16,000-workflow scaling, real regional latency and production SLOs are not qualified by these tests.

- [P5 benchmark evidence](https://github.com/thanhhaictld/workflow-core/actions/runs/48095770295)
- [P6 benchmark evidence](https://github.com/thanhhaictld/workflow-core/actions/runs/48099072681)
- [P6 failover matrix](https://github.com/thanhhaictld/workflow-core/actions/runs/48099072557)
- [P6 observability smoke](https://github.com/thanhhaictld/workflow-core/actions/runs/48099072860)

## Further reading

[Implementation and rollout record](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/docs/processor-affinity.md) · [Topology and policy contracts](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/src/WorkflowCore.Hub/HubProcessorTopology.cs) · [Native activity registration sample](https://github.com/thanhhaictld/workflow-core/blob/master/scaling/sample/onboarding/WorkflowCore.Provisioner.Host/Program.cs) · [Configuration reference](../reference/configuration.md)
