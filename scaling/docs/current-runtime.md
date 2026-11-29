# Distributed Hub architecture — primary execution path

> **Architecture decision:** The Hub-native runtime uses **partition-owned,
> in-memory candidate matching and fenced SSE task delivery** as its primary
> distributed execution model. PostgreSQL is the authoritative task/lease,
> workflow-history and result store.
>
> This is the selected architecture for the `make ups-16`
> development/benchmark presets. It remains under correctness and failover
> validation; enabling a development preset is not a production readiness claim.
> This document supersedes the alternative transport proposals listed in
> [historical matching investigations](README.md#historical-investigations).

## Architecture at a glance

```mermaid
flowchart LR
    API[Clients and monitor] -->|REST| GW[Hub Gateway replicas]
    PR[Provisioner / processor] -->|shard grants over REST| OWN[Current partition owners]
    PR <-->|SSE committed lease assignments| OWN
    PR -->|REST heartbeat and fenced results| GW
    GW --> PG[(PostgreSQL)]
    OWN -->|bounded indexed candidate pages| PG
    OWN --> BUF[Bounded per-generation candidate metadata]
    BUF --> MATCH[Match type / version / workflow pins to live credits]
    MATCH --> ADMIT[Bounded concurrent claim-by-ID admission]
    ADMIT -->|row locks, owner fence, journal, commit| PG
    ADMIT -->|committed leases only| OWN
    TIMER[Embedded Hub scheduler] -->|timers / durable runnable tasks| PG
    PG -.->|committed notifications + reconciliation| OWN
```

The Gateway hosts generic REST management and coordination, **not business
workflow handlers**. The embedded scheduler is a distinct internal module; it
persists timers and makes work runnable. A Provisioner or processor process
registers C# workflow definitions and typed activity handlers. It receives
workflow and activity assignments over one SSE stream per owner and commits
results through Hub REST. Database credentials stay with Hub infrastructure.

### Clear ownership boundary

| Component | Authoritative for | Not authoritative for |
| --- | --- | --- |
| PostgreSQL | Task state, owner/lease epoch, attempts, workflow revisions, history | Worker connections |
| Matching owner `(hub, partition, owner epoch)` | Live demand, advisory candidates, bounded reservations, SSE sessions | Durable task existence or permission to execute |
| Processor | Independent activity and workflow credit budgets, side-effect idempotency, heartbeat progress | Task scheduling or overriding a stale lease |
| Scheduler | Making persisted timers and workflow work eligible | Worker matching or delivery |

Every matching owner is itself elected and fenced in PostgreSQL. Partition
assignment uses `task.partition_id % matchingPartitionCount`; candidate
discovery requires a matching count that divides 64. A partition routes tasks
to an owner. Multiple workers can hold leases in the same partition. Activity
registration declares identity, version, partition count and its optional
contract. Worker credits indicate available execution slots. The PostgreSQL claim
gate bounds concurrent admission SQL. Hub quotas and strict ordering are retired.

## End-to-end assignment

1. **Task becomes ready:** the workflow engine or timer scheduler commits the
   durable task. When experimental task-ID hints are enabled, migration 032
   emits a transaction-committed exact-ID hint for
   immediately ready inserts and task state/epoch/readiness changes. The owner
   hydrates current task metadata in bounded ID batches; hints are advisory and
   may be duplicated, reordered, or lost. The indexed candidate reader still
   reconciles startup, ownership takeover, overflow, eviction, missed hints,
   due tasks and expired leases.
2. **Discover once, share across workers:** the current owner reads paginated,
   index-backed task identity, routing and deadlines, with cached workflow pins. It holds bounded candidate buffers and cursors per
   owner generation. No task is leased just for appearing in memory.
3. **Match to available demand:** each connected worker SSE session advertises
   sequenced free-slot credits. The matcher pairs a compatible buffered
   candidate with **one** credit. Capability and workflow-definition version
   checks are repeated in PostgreSQL. Sequence is a preference across currently
   buffered, compatible candidates. Earlier waiting credits get the first match.
4. **Claim authoritatively:** a bounded, concurrent admission worker locks and
   validates matching ownership and task eligibility in PostgreSQL. A batch of
   one or more selected task IDs is claimed atomically. The transaction writes
   the new task lease epoch, attempts and workflow history before committing.
5. **Push committed leases in bounded batches:** the partition owner reserves
   up to **four worker credits per acquisition turn**, matches eligible
   candidates, then sends an individual `task.assigned` SSE event for every
   committed lease in that batch. **One-shot candidate credits are retired
   after confirmed admission**; SSE session delivery IDs continue to account
   for leased worker slots until worker progress/release. An uncertain COMMIT
   remains quarantined instead. Completion/failure acknowledgements also retire
   any matching credits still retained for a resolved lease.
6. **Execute and complete:** the worker checks its local semaphore, deduplicates
   `(taskId, epoch)`, executes handlers and uses REST to heartbeat and
   submit the fenced result or native workflow commit. Completion can make
   dependent work ready and notify the owner.

The candidate reader runs independently of bounded admission workers and the
uncertainty reaper. The admission path and discovery each have bounded concurrency. `WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY`
controls the maximum number of local admission groups (default 2). The
existing PostgreSQL claim gate still applies and should not be configured
higher than the available connection budget.

The established candidate matcher remains enabled in the normal presets via
`WFC_HUB_MATCHING_CANDIDATES_ENABLED=true`. Its indexed discovery query pages
bounded task identity and routing fields; the registry accounts for page
memory. The reader batches uncached workflow-pin lookups.
The independent experimental `WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED` remains
false by default.

### Task-ID hint coverage and recovery

Migrations 032 and 035 install the task notification function. It tracks
task state, due time and lease epoch. The existing partition-owned in-memory matcher remains the normal
architecture and is controlled by `WFC_HUB_MATCHING_CANDIDATES_ENABLED`.
Exact task-ID payloads and hydration are a separate experimental opt-in through
`WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED=true`; Hub task-writer connections set
the corresponding PostgreSQL session flag. When this new flag is disabled,
the trigger emits coarse readiness payloads for ready inserts and transitions
to readiness. A mixed-version
exact-ID payload is conservatively converted to the existing coarse candidate
rescan. Exact hints route by hub, task ID and task partition; each owner reads
the row's current state and bounded workflow-pin metadata before adding,
updating or safely removing the advisory entry. Lease-heartbeat updates do not
emit hints. Future tasks becoming due and leases expiring without a task-row
update remain indexed PostgreSQL discovery streams; no future-task timer heap
or sequence-watermark feed is used. Deletes rely on authoritative admission and periodic recovery.

In exact-ID opt-in mode, an exact hint is emitted per immediately ready insert and
relevant state/epoch transition, so workflow fan-out, claims, retries and
completions produce per-task notifications.
Outbox
mode stores each notification separately and the dispatcher deletes those rows
in the notification transaction. Heartbeats do not add event rows. The bounded
`workflow_hub_candidate_task_hints_received`, `..._deduped`, `..._dropped`,
`workflow_hub_candidate_hydration_calls`, and `..._rows` counters report the
fast path without task or hub labels. Recovery requests carry only a bounded
reason tag (`listener_overflow_or_invalid_payload`, `exact_queue_memory_pressure`
or `hydration_failure`).

Exact ID hints are deduplicated in bounded listener and owner queues. Queue
overflow, malformed payloads and hydration failures request recovery; bounded
periodic scans remain the fallback if even that recovery hint is lost. Local Gateway
durable mutations publish a conservative candidate rescan after commit. The
existing two-second ready-hub reconciliation also requests recovery for each
currently ready hub, preserving the previous missed-hint and disabled-LISTEN
wakeup envelope; it does not run for every exact ID event. The registry keeps
recovery pages bounded and shares service between exact batches and indexed
pages. Each sweep captures a database cutoff and checks for expired leases in
its matching partition. When none are visible at capture, the registry skips
expiry pages for that sweep. Its ten-second recovery cadence captures a fresh
cutoff for later expiries, due-time passage and work missed between ready-hub
reconciliations. The separate typed
recovery hints continue to serve the legacy matcher. Old-schema coarse
notifications can still request a candidate rescan, so metadata-discovery
reduction depends on workload and rollout.

The listener channel holds at most 512 hints and each coalescing pass reads at
most 128 hints; matching JSON is capped at 512 UTF-8 bytes, so one pass holds
at most 64 KiB of payload plus bounded set/object overhead. Overflow sets an
atomic recovery flag; the publisher consumes it once at the pass
boundary so concurrent overflow remains visible for the next pass. Invalid JSON
and failed hydration also request recovery. Exact batch failures count toward
the recovery turn budget, and if exact queue memory blocks a page reservation,
advisory IDs are released to make room for indexed recovery. Existing reservations
and uncertain claims remain pinned.

Hydration probes the primary key for requested IDs. SQL suppresses oversized
identity text before returning it. The reader deduplicates IDs and charges the
ID array against the wire budget. Indexed discovery uses the same identity
fields. A bounded workflow-definition LRU serves both discovery and hydration.
Missing pins remain advisory and PostgreSQL checks the worker pins at admission.
See [candidate metadata enrichment](hub-candidate-metadata-enrichment.md).

With default coordinator limits, pending exact IDs are capped at 1,024 per
owner and 32,768 process-wide, charged at 64 bytes each; one hydration batch is
at most 128 IDs and 64 KiB of metadata. Persistent candidate entries remain
under the existing 4 MiB per-partition and 64 MiB process budgets.

The 030 notification outbox is transactionally populated and dispatches
notifications while deleting rows in the same transaction. It is not a
replayable task feed: a disconnected listener can miss an already-dispatched
ID, so bootstrap/takeover and periodic indexed recovery remain required.
Install additive migrations 032 and 035 in every schema setup path before deploying the
new listener. CI fixtures, the development script and Compose initialization
apply it after 031. Old listeners
ignore the added JSON field and fall back to typed readiness scans; the new
listener accepts old coarse payloads. Rolling back the application does not
require reversing 032 or touching task data; retaining 032 preserves the old
notification contract. If reverting the migration is required, restore the
030 function/trigger only after old application instances are running.

## SSE sessions and capacity

A native processor holds one persistent SSE connection to each reachable Hub
owner that serves its registered namespaces. That stream carries assignments
from all relevant matching shards on the owner, for both task kinds.
Processors discover the current owner and epoch per shard, validate the direct
origin against `WFC_HUB_PUSH_TRUSTED_OWNERS`, and use authenticated REST to offer
credits. Shard movement within an existing owner's connection requires no new
stream. Gateway process incarnations have distinct matching owner identities,
including when they restart with the same configured node name and URL.

The native endpoints are under `/api/hub/workers/multiplexed-push`. The topology
endpoints discover and elect shard owners. `POST /sessions` registers
capabilities and independent execution limits, `GET /sessions/{id}/events`
streams results, and `PUT /sessions/{id}/grants` submits sequenced credit
grants. `DELETE /sessions/{id}` stops further admission. `POST /retired` checks
whether a specific uncertain grant can be released. The authenticated
compatibility claim, readiness and single-shard push routes remain available
for existing callers. Deploy Gateway support before updating native processors.

The coordinator reserves each credit against one task-kind budget and one
shard until a grant result accounts for it. A grant requests up to four tasks
under one captured owner epoch. A successful result returns committed leases
and releases unused credits. A short, empty result acknowledges that the
owner stopped trying to admit that grant. Slots stay reserved while assigned
tasks execute or their completion is uncertain. The coordinator probes idle
shards in rotation and prioritizes spare credits for shards returning work.
An idle shard with outstanding demand only holds its probe credit, allowing
busy shards to use the remaining slots. Activity and workflow capacity stay
independent, including across namespaces.

PostgreSQL admits tasks under the matching-owner fence and commits before the
Gateway writes the SSE frame. REST heartbeats and results use the independent
task epoch and the grant's lease owner. Sequenced grants prevent repeated
admission, and the processor processes a result only once for the matching
session and grant. Candidate credit pressure may use the same owner-fenced
SQL fallback.

Set `WFC_HUB_PUSH_ENABLED=true` on native processors and Hub replicas.
Every worker incarnation starts with a fresh ephemeral processor identity and
registers its execution slots on new Hub SSE sessions. **Workers are stateless
across process restart and pod rescheduling**: no credit journal, persistent
volume, or prior identity is required. In-flight grants and running assignments
are accounted for in memory only during that live worker incarnation.

When a worker disappears, the Hub closes its old SSE session and cancels
uncommitted matching credits. PostgreSQL task leases already committed against
that session remain fenced until completion or expiry. A replacement can offer
fresh capacity immediately, but cannot reclaim tasks with an unexpired lease.
A worker that remains alive after a transient SSE disconnect retains its
in-memory grants and reconciles uncertain outcomes via the Hub's `/retired`
endpoint. This does not grant exactly-once external side-effect semantics.

## Failover and delivery uncertainty

| Failure point | Recovery and safety |
| --- | --- |
| Owner lost before claim | New owner re-reads durable candidates and receives fresh worker credits |
| Owner lost after commit, before SSE send | Lease survives; no replay is assumed; expiry and fenced reclaim recover task |
| SSE stream disconnect | Running tasks keep their slots and can finish over REST. For unaccounted grants, the processor closes the old session and waits for proof of retirement |
| Old Gateway unreachable | A reachable Gateway waits for a changed or expired PostgreSQL owner epoch and checks the grant's durable task leases |
| Commit result ambiguous | The grant holds its credits. Retirement waits behind any admission transaction that holds the owner lock and checks for live task leases |
| Processor restarts or misses heartbeat | New incarnation registers with no prior worker state. Old uncommitted credits are cancelled by the Hub; expired committed leases remain eligible for fenced reclaim under a later task epoch |
| Notification dropped | Cursor-based bounded reconciliation restores discovery |
| Database unavailable | No in-memory-only task admission or result commit is permitted |

A failed SSE send can still consume an attempt without execution, because
the current implementation increments `attempts` when PostgreSQL grants the
lease. Receipt-versus-execution attempt accounting is **not yet separated**.
The runtime provides at-least-once execution, not exactly-once external side
effects. Activity handlers must use the stable dispatch key or equivalent
downstream idempotency.

## Standard development deployment

The supported main development preset layers the base stack, HA owner routing
and matching shards together:

```bash
make obs-setup
make ups-16
```

The standard preset configures two Hub replicas, four matching partitions,
the existing in-memory candidate matcher, PostgreSQL claim admission and
worker SSE push; experimental exact-ID hydration is off unless explicitly
enabled. The
important environment settings are:

| Setting | Main preset |
| --- | --- |
| `WFC_HUB_MATCHING_ENABLED` | `true` on Hub replicas |
| `WFC_HUB_MATCHING_CANDIDATES_ENABLED` | `true` (existing in-memory candidate matcher) |
| `WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED` | `false` (experimental exact-ID hydration opt-in) |
| `WFC_HUB_PUSH_ENABLED` | `true` on Hub replicas and workers |
| `WFC_HUB_MATCHING_PARTITIONS` | `4`, consistent on Hub and worker |
| `WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY` | `2` (per Hub) |
| `WFC_HUB_CLAIM_ADMISSION_LIMIT` | `3`, DB-pool protection |
| `WFC_HUB_MATCHING_ADVERTISE_URL`, `WFC_HUB_MATCHING_PEERS` | Direct reachable and trusted owner URLs |
| `WFC_HUB_PUSH_TRUSTED_OWNERS` | Exact permitted worker-to-owner origins |
| `WFC_HUB_TASK_SSE_PUSH`, `WFC_HUB_WORKER_CAPACITY_FANOUT` | `false` in the primary preset; retained worker modes are independent, with SSE taking precedence |
| `WFC_HUB_PG_OPTIONS` | `-c wfc.hub_notification_outbox=on` on both Hubs |
| `WFC_HUB_OUTBOX_ENABLED` | `true` (dispatcher on both Hubs) |

For a two-Hub stack, verify both instances have the same partition count,
migration 029 is installed, direct owner URLs resolve from processors, and
the load balancer does not buffer SSE. `WFC_HUB_AUTH_TOKEN` and database
secrets remain necessary for local setup; production authentication and
tenant isolation require separate security review.

### Monitoring

The authenticated `GET /api/hub/workers/transport-diagnostics` reports
`candidateEnabled`, `candidateCredits`, `candidateReservations`,
`candidateUncertain`, `candidateBuffered`, `candidateAdmissionsActive`,
connected push sessions and claim/delivery counters. A processor can offer
credits to multiple shards on one connected session. Compare connected
sessions to reachable owners and candidate credit counts to offered execution
capacity. Failover tests verify bounded credits and sessions after completion.

Track workflow/task backlog, schedule-to-start p95/p99, actual lease
expiries, attempt exhaustion, owner epoch changes, admission wait, active PostgreSQL connections and activity completion p95/p99. Avoid
treating reduced HTTP calls alone as throughput proof.

Candidate matcher attribution is available through
`workflow_hub_candidate_match_lock_duration_seconds`,
`workflow_hub_candidate_match_entries_checked`,
`workflow_hub_candidate_match_compatibility_checks` and
`workflow_hub_candidate_match_unmatched_credits`. These describe work in
indexed task-type/version queues, including workflow-pin, reservation and
admission-deferral checks. Both ordinary and backpressured credit allocation
use the same indexed search. Demand-to-admission latency and batch fill are recorded separately
from PostgreSQL claim duration. The repeatable in-memory 400/4,000
lane profile is `HubCandidateMatcherProfileTests`; its timings are diagnostic,
not unit-test thresholds. SQL discovery and admission remain competing costs;
see the [15 November PostgreSQL review](postgresql-4k-review-2026-11-15.md).

One local Release profile run (16 credits against one indexed workflow task
type/version queue; no PostgreSQL) recorded:

| Candidate entries | Workflow pins | Matching time | Reservations |
| ---: | --- | ---: | ---: |
| 400 | compatible | 0.09 ms | 16 |
| 400 | mismatched | 7.89 ms | 0 |
| 4,000 | compatible | 4.68 ms | 16 |
| 4,000 | mismatched | 87.05 ms | 0 |

This is a single synthetic sample, sensitive to JIT and cache state. It
confirms that mismatched workflow-pin work can grow with entries in a shared
type/version queue; it is not a production workload comparison or evidence of
an end-to-end throughput gain. Repeat with warmup and multiple samples when
using it to compare matcher changes.

The golden preset baseline has candidate backpressure, concurrent admission,
and cross-worker batching enabled, admission concurrency 2 per Hub, and batch
cap 32. Vary cross-worker batching separately from admission concurrency when
profiling. The fact that one partition admits at a time and its owner row is
locked through commit leaves a testable admission-ceiling hypothesis, not a
proven bottleneck. Four admission groups are not four executing tasks: each
group can contain multiple leases, and task execution continues after commit.
Any experiment with concurrent admission for one partition must be opt-in and
retain owner fencing, SQL claim gating, renewal/takeover safety, cancellation and uncertain-commit quarantine. No such concurrency
change is enabled by this instrumentation.

For a controlled follow-up, use an isolated PostgreSQL 17 database and compare
the unchanged golden preset against `WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY=1`
and `=2` with the same fixed workflow/task mix, pool 12, claim gate 3, batch cap
32 and cross-worker batching enabled. Repeat with cross-worker batching
disabled as a separate factor, with warmup and multiple measured runs. Capture
completed tasks/s, queue and admission p95/p99, claim-gate wait, matcher lock
and scan histograms, SQL statement calls/time/buffer hits, lease uncertainty,
attempt and history conservation. Compare SQL discovery
and admission costs because the 15 November review found them to be competing
cost explanations. If these runs still indicate per-partition owner-row
serialization, prototype a concurrent-per-partition owner-fenced variant only
in a separate opt-in branch. Include owner renewal during admission, takeover
at expiry, lock order, cancellation and ambiguous commit tests before any
performance comparison; `FOR SHARE` is only a candidate lock-mode experiment
if those cases prove it safe. No isolated per-partition variant has been
measured or qualified here, so the admission ceiling remains unresolved.

### Delivery-attempt accounting follow-up

PostgreSQL currently increments `attempts` and persists attempt history when it
grants a lease, before SSE delivery. A failed send or missing receipt is an
unknown outcome: the worker may have received and started the task. Do not
refund the attempt or treat a missing acknowledgement as proof of non-execution.
The follow-up protocol should add separate bounded delivery and execution
observability while retaining the lease and stale-worker fencing:

1. Persist an append-only delivery record tied to `(task_id, lease_epoch)` with
   `Pending`, `Sent`, `Received`, `Started`, `RejectedBeforeStart`,
   `LeaseExpired` or `Unknown` transitions. Keep task attempt/history rows as
   the execution lease-grant record for backwards compatibility.
2. Add idempotent, epoch-fenced `received` and `started` receipts. `received`
   is diagnostic only; `started` records worker intent but cannot prove that
   external side effects did or did not happen. Completion remains the durable
   execution outcome.
3. Bound resend to the same live `(task_id, epoch)` and delivery ID while its
   lease remains valid. Never create a new epoch just because a send or receipt
   timed out. After lease expiry, the existing authoritative reaper/takeover
   decides whether the task is retryable; keep a separate bounded delivery
   churn limit for operator visibility rather than consuming execution retry
   budget silently.
4. On ambiguous send, disconnect, cancellation or lost acknowledgement, mark
   delivery outcome `Unknown`, quarantine the matching credit until durable
   lease retirement is confirmed, and expose both delivery uncertainty and
   execution attempts. A fenced explicit `RejectedBeforeStart` may be recorded
   but must not bypass the authoritative lease/owner checks.

This needs an additive migration and failure-injection tests for lost SSE,
lost receipts, duplicate receipts, same-epoch resend, expiry, takeover,
attempt/history conservation and stale completion. It is a protocol design
follow-up, not a counter-only adjustment.

### Task index cleanup

Migration `031_hub_retire_compatibility_claim_indexes.sql` drops these five
non-unique compatibility claim indexes with `DROP INDEX CONCURRENTLY IF EXISTS`:

- `ix_hub_task_claim_hub_sequence`
- `ix_hub_task_claim_capability_sequence`
- `ix_hub_task_claim_capability_bucket_sequence`
- `ix_hub_task_ready_capability_sequence`
- `ix_hub_task_ready_capability_bucket_sequence`

Compose, `scripts/dev.ps1 db-schema` and current CI setup skip their original
index-only migrations (023 and 025–027), then apply 031 after 030 with
autocommit, never inside a transaction block, followed by additive migration
032 for task-ID hints. Repeated application of 032 is safe.
Task data, unique indexes, the three candidate discovery indexes, the global
claim-sequence index, readiness/expiry, and reconciliation indexes
are retained. Migration 028 remains in the repository for databases where it
was previously installed; active setup does not apply or reverse it.

Compatibility SQL claims and the capacity fallback remain available, but their
performance without these indexes requires workload validation. To restore the
previous index set for a compatibility rollback, explicitly reapply migrations
023 and 025–027 after normal setup; their index builds can block writes. Use
equivalent `CREATE INDEX CONCURRENTLY` statements outside a transaction for an
online restore. Subsequent normal schema setup applies 031 and removes them again.

Migration `039_hub_retire_task_operations_index.sql` removes the broad
`ix_hub_task_operations` index on existing databases. Run it with autocommit.
Migration 011 still creates the monitor sample table and the workflow operations
index. If a deployment needs the former task index for selective monitor reads,
restore it explicitly outside a transaction after normal schema setup.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_hub_task_operations
    ON wfc_scale.hub_task (hub_id, partition_id, task_type, state, due_at);
```

### Verification

```bash
dotnet build scaling/WorkflowCore.Scaling.slnx -c Release
pwsh -NoProfile -File ./scripts/dev.ps1 test
# Requires the local PostgreSQL container and Release binaries:
make obs-matcher-failover
```

The failover suite runs **before-claim**, **after-claim/pre-send**, and
**during-execution** owner failures against isolated test databases. It asserts
owner takeover, candidate mode active on both Hubs, reconnected SSE sessions,
bounded reconnect latency, eventual completion, partition routing, side-effect
observations, stale heartbeat rejection and matching-credit conservation.
The PostgreSQL suite also covers ambiguous admission and processor accounting.

The [14 November SSE benchmark](hub-push-benchmark-2026-11-14.md) did
**not** enable the candidate-matching feature flag: its 4,000-lane result
is evidence about the SSE transport, not a combined candidate+push p95 claim.

## Other code paths and historical work

Adaptive HTTP claims remain for fenced pull fallback and mixed-capability
lanes; the former single rotating long-poll worker mode has been removed.
Multi-Hub-capability lanes use the supported adaptive fallback until per-Hub
session fan-out is implemented. The original
upstream engine and direct-PostgreSQL `DistributedWorkPump` are separate
projects and are not part of this Hub-native architecture. Do not run legacy
background consumers against the same workflow state.

For implementation details see [native workflow contracts](hub-native-fluent-runtime.md),
[task store](../src/WorkflowCore.Hub/HubTaskStore.cs),
[matcher](../src/WorkflowCore.Hub.Gateway/HubCandidateAcquisition.cs),
[multiplexed push](../src/WorkflowCore.Hub.Gateway/HubMultiplexedPush.cs),
[processor credits](../src/WorkflowCore.RemoteExecution/HubPushProcessor.cs)
and the [documentation index](README.md).
