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
and `HubAccessContext`. It is not an OAuth implementation. A host must
register a trusted adapter and apply migration 044 before setting
`WFC_HUB_TENANT_ISOLATION_ENABLED=true`. Missing adapter or unvalidated schema
fails startup. The standalone development host has no adapter by default.

Apply migration on a dedicated test database first, using a migration role
(not the restricted runtime role):

```sh
psql -v ON_ERROR_STOP=1 -f scaling/sql/044_hub_tenant_isolation.sql
psql -v ON_ERROR_STOP=1 -f scaling/tests/hub-tenant-isolation.sql
```

Migration 044 is an explicit security cutover, not part of the legacy
benchmark schema rollout. Existing tests that intentionally mutate hub_id
must use the pre-cutover test schema or be adapted for the new invariant.
Do not switch a running deployment between legacy and isolation modes, or
mix modes across replicas; drain leases and deploy uniformly. Database
runtime credentials must not be able to disable constraints or triggers.

Scoped mode checks the requested Hub/operation, resource ownership, and
workflow-runtime lease access. Direct task and workflow detail reads also
use Hub-scoped store methods. Pull and multiplexed SSE claims hash the
verified principal together with the protocol worker/lease-owner identifier;
result and recovery requests use the same mapping. The session gate binds
grants and stream attachment to the verified principal.

The draft deliberately denies unreviewed global monitoring/catalog routes,
legacy single-shard SSE and remote transitions instead of allowing unscoped
access. Full per-route integration coverage, explicit scoping of remaining
store APIs, workflow runtime read/lease transaction atomicity, affinity
policy binding, continuous stream token expiry/revocation, transport and
fast-path qualification (including the separate gRPC experiment) remain
required. The existing shared-token development mode is not tenant safe.

The separate schema CI job exercises the new relational constraints and
idempotent replay on a minimal Hub schema. It does not substitute for full
runtime/upgrade/adversarial integration tests or a performance benchmark.
