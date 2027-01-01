# Hub tenant isolation — implementation plan

## Decision (P0)

Treat an existing `hub_id` as the runtime security namespace. It is not a
matching partition, OAuth tenant ID, customer organization or processor ID.
An external control plane may map organizations to multiple Hubs. No new
`tenant_id` is needed in the execution schema.

The external authorization provider owns identity issuance, role assignment and
policy evaluation. The Gateway is the enforcement point. P1 (OAuth/OIDC
integration) is explicitly deferred. Never trust identity or Hub permissions
from request JSON, arbitrary HTTP headers, or a raw worker identifier.

## Delivery sequence

| Phase | Scope | Acceptance |
| --- | --- | --- |
| P0 | Provider-neutral authenticated principal and Hub permission contract; secure mode fails closed | Missing resolver fails startup; missing identity denied; no implicit wildcard |
| P2 | Mandatory Hub scoping on public endpoints; unknown/unsupported routes denied in secure mode | Cross-Hub IDs, event injection, registration and global diagnostics rejected |
| P3 | Bind processor claims, leases, sessions, topology, recovery and continuation to verified principal | Cross-principal completion, heartbeat, stream attachment and failover denied |
| P4 | Tenant-aware store operations, composite relationships, migration checks | Cross-Hub references rejected by DB; no silent repair of existing mismatches |
| P1 (later) | External OAuth resource-server middleware and authorization adapter | Validate issuer, audience, expiry, principal, Hub permissions, revocation and stream lifetime |
| Follow-up | RLS, quotas, security telemetry, performance and full adversarial qualification | No production rollout before all gates pass |

## Invariants

* An authorized Hub scope is resolved from trusted authentication/policy context.
* All public resource operations are constrained to the authorized Hub. An ID
  is not an authorization capability. Deny unknown resources without exposing
  their existence.
* Worker capabilities and affinities may narrow, never extend, authorized scope.
* Processor principal is stable across reconnects; incarnation and grant IDs
  are separate. Bind persisted lease owners to the principal, not a client
  assertion. Verify authorization before every heartbeat/result/commit.
* Every child with an explicit Hub must agree with the parent workflow's Hub.
  Parent-derived children must not reference a different workflow/task.
* Unscoped operator diagnostics and compatibility transport paths are denied in
  isolation mode until reviewed. Legacy development token mode is not a
  multi-tenant deployment.
* Shared internal scheduler and matcher can process all Hubs; their internal
  privilege must not be reachable through public handlers.

## Rollout

Keep the existing benchmark mode unchanged for compatibility. Explicitly enable
isolation mode only with a trusted resolver configured; no fallback to the
development bearer token. Review all direct/legacy/experimental transports
before deploying tenant-facing traffic. Drain active work when switching lease
owner formats. Apply database migration after checking existing relationships;
fail on mismatches, do not infer ownership from potentially corrupt rows.

## Test matrix

Use two Hubs with identical definitions, activity types, event keys, request
keys and run IDs, plus two distinct processor principals. Test read/write,
list/overview, registration, event publication, claim, heartbeat, completion,
native commit, session attach/grant/close, retirement recovery and failover.
Verify no state or lease changed on denial. Exercise nullable standalone task
workflow references and cross-Hub foreign keys. Compare equivalent secure
throughput and p95/p99 against the same baseline. Unknown route/transport must
fail closed, and scoped mode without an adapter must not start.

This plan is not a production-readiness claim. P1 and all unqualified
transport paths remain release blockers.

## Draft implementation and deployment gate

The draft implements an explicit adapter contract `IHubAccessContextResolver`
and `HubAccessContext`. OAuth remains deferred. A host must register a trusted
adapter and apply migrations 044 and 045 before enabling
`WFC_HUB_TENANT_ISOLATION_ENABLED`. The flag accepts case-insensitive
`true`/`false` and `1`/`0`. An unset flag selects development mode. Invalid
values, a missing resolver, and an unvalidated isolation schema fail startup
even when a development token is configured. The standalone development host
has no adapter by default.

Master now includes the golden distributed gRPC/dual-stream and direct-continuation
runtime. Its transport and peer RPCs still use shared credentials rather than the
provider-neutral tenant principal. Scoped mode deliberately rejects startup with
`WFC_HUB_TRANSPORT=grpc`, `WFC_HUB_CONNECTIVITY_MODE=distributed`, or
`WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=true`. Direct-continuation offers are
also denied at the scoped completion endpoint. Use REST with pull or multiplexed
SSE for scoped validation. Unscoped development/benchmark mode retains master’s
gRPC, logical owner sessions and direct-continuation path. Qualify the golden
transport separately before enabling it for tenant traffic.

### Preflight and cutover

Use a migration role and rehearse on a dedicated copy. Inspect task and timer
associations with workflows, then inspect the three journals. These queries
report rows that would fail validation, including missing parents, mismatched
Hubs, and task references to a different workflow in the same Hub.

```sql
SELECT 'task' AS relation, t.id, t.hub_id, t.workflow_id
FROM wfc_scale.hub_task t LEFT JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
WHERE t.workflow_id IS NOT NULL AND w.hub_id IS DISTINCT FROM t.hub_id
UNION ALL
SELECT 'timer', t.id, t.hub_id, t.workflow_id
FROM wfc_scale.hub_timer t LEFT JOIN wfc_scale.hub_workflow w ON w.id=t.workflow_id
WHERE w.hub_id IS DISTINCT FROM t.hub_id;

WITH references_to_tasks AS (
    SELECT 'history' AS relation, workflow_id, task_id FROM wfc_scale.hub_workflow_history
    UNION ALL
    SELECT 'attempt', workflow_id, task_id FROM wfc_scale.hub_task_attempt
    UNION ALL
    SELECT 'event', workflow_id, task_id FROM wfc_scale.hub_workflow_event
)
SELECT r.relation, r.workflow_id, r.task_id, t.workflow_id AS task_workflow_id
FROM references_to_tasks r LEFT JOIN wfc_scale.hub_task t ON t.id=r.task_id
WHERE r.task_id IS NOT NULL AND t.workflow_id IS DISTINCT FROM r.workflow_id;
```

An older standalone enqueue may have supplied a UUID solely to compute its
routing partition. Verify its purpose and Hub using the original enqueue
records or application data. For a verified routing-only association with
no workflow or dependent journal, explicitly clear the task's
`workflow_id` while retaining its persisted `partition_id`. Coordinate
retries for those historical enqueue keys with the producer and use an
actual same-Hub workflow ID or omit the association for new enqueues. For a
real association restore the verified parent or correct the specific
relationship using authoritative records. Preserve journal evidence,
including historical event task IDs for tasks deleted before 045, when
reconciling those rows. Leave ownership unresolved and keep the cutover
blocked when evidence is insufficient.

Drain processor leases and push sessions, and finish or otherwise resolve
sequential compatibility runs before enabling isolation. Stop old writers
for the cutover and apply migrations in order. An installation already on
044 applies 045 directly. Validation fails and rolls back when a
relationship is invalid. Schedule the scans and schema locks for a
maintenance window.

```sh
psql -v ON_ERROR_STOP=1 -f scaling/sql/044_hub_tenant_isolation.sql
psql -v ON_ERROR_STOP=1 -f scaling/sql/045_hub_tenant_isolation_integrity.sql
psql -v ON_ERROR_STOP=1 -f scaling/tests/hub-tenant-isolation.sql
```

The legacy benchmark rollout omits this explicit cutover. Deploy all Hub
replicas in the same mode. Keep schema ownership and the ability to disable
constraints or triggers with the migration role. Each Hub Gateway runtime
role needs SELECT on `wfc_scale.hub_push_recovery_key`. Keep the signing key
private to trusted Hub infrastructure and preserve it across reinstalls or
database restores while recovery is required. The migration preserves the
key on replay. Replacing the key invalidates existing recovery proofs.

Task deletion still cascades its attempts and retains workflow events.
The retained events keep their workflow and clear the deleted task
association. Workflow history retains its existing task-deletion restriction.

### Scoped execution

Scoped mode checks the requested Hub/operation, resource ownership, and
workflow-runtime lease access. Direct task and workflow detail reads also
use Hub-scoped store methods. Runtime reads verify the Hub, principal and
active workflow-task lease within the runtime read transaction. The native
workflow snapshot and unread inbox use the same PostgreSQL snapshot. A
concurrent lease write can trigger one recheck using a fresh snapshot. Pull
and multiplexed SSE claims hash the
verified principal together with the protocol worker/lease-owner identifier;
result and recovery requests use the same mapping. The session gate binds
grants and stream attachment to the verified principal. The issuing Gateway
signs the session identity against the same principal. Replicas verify that
proof before checking durable owner and task leases, including when a grant
was never accepted or its result was lost.

Isolation admits new native definitions and workflow starts. Pull and
multiplexed admission exclude sequential workflow tasks and the dependent
activity work that would wake a sequential run. The scoped boundary denies
remote transitions, legacy single-shard SSE, and unreviewed global monitoring
and catalog routes. Development mode keeps its existing compatibility paths.
Full per-route integration coverage, explicit scoping of remaining store
APIs, affinity policy binding, continuous stream token expiry/revocation,
and transport and fast-path qualification (including the now-merged golden gRPC
and direct-continuation path) remain required.

The schema CI job exercises upgrade rejection, retry, and replay on a minimal
Hub schema. Distributed-runtime CI applies both cutover migrations to the full
Hub schema and enables the real HTTP and replica-recovery tests with
`WFC_TEST_HUB_TENANT_ISOLATION=1`. Those tests require a disposable PostgreSQL
database and a test role with permission to create a temporary database.
