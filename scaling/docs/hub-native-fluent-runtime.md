# Native fluent workflows in the Provisioner

Start with the [current runtime guide](current-runtime.md) for architecture,
task transport, matching and the current migration baseline. This page covers
the native application contract.

The combined Provisioner runs Workflow Core decisions and activity workers over
Hub REST/SSE. Hub stores opaque snapshots and durable work. It never loads workflow
assemblies or evaluates C# expressions. The application host does not open
PostgreSQL connections.

## Register workflows and typed activities

Keep upstream `IWorkflow<TData>`, `IWorkflowBuilder<TData>`, step bodies, mappings,
and error handlers. Register the Hub and partitions separately from the workflow's
code-defined ID and version:

```csharp
services.AddHubWorkflowRuntime(options =>
{
    options.HubUrl = "http://localhost:5100";
    options.Token = configuration["HubToken"]!;
    options.WorkflowConcurrency = 8;
    options.ActivityConcurrency = 16;
})
    .AddWorkflow<OnboardingWorkflow, OnboardingData>("onboarding", partitions: 32)
    .AddActivity<ProvisionTenant>("onboarding", "provision-tenant", version: 2, activity =>
    {
        activity.Partitions = 32;
        activity.Concurrency = 20;
        activity.ResourceName = "tenant";
        activity.ResourceField = "tenantId";
        activity.ResourceCapacity = 1;
        activity.StrictFifo = true;
        activity.Input(step => step.TenantId).Output(step => step.WorkspaceId);
    });
```

Ordinary steps run in the native executor. Registering a step type as a Hub
activity routes that type through durable activity work. Native mappings run
before dispatch and after successful results. The worker receives declared
properties, pointer context, persistence data, and a cancellation token. Workflow
data stays in the decision host. Put shared workflow-data mutations in ordinary
native steps.

One activity registration supplies publication, worker capability, property
contract, and Hub resource policy. Hub enforces resource limits across hosts.
Each processor configures separate total workflow and activity slots. A waiting
workflow releases its workflow slot.

Input properties stay at the payload's top level for resource admission. Typed
values also travel in an adapter envelope so boxed numbers, DTOs, arrays, and
pointer persistence retain their CLR types. Fields beginning with `__hub` are
reserved for the adapter.
The typed-value envelope carries the marker `$hubValueFormat: v1`.

For native `.Activity(...)`, select a property for its entire parameters value
and a property for its result:

```csharp
runtime.AddActivity<Calculate>("billing", "calculate", 2, activity => activity
    .ActivityParameters(step => step.Request)
    .Output(step => step.Response)
    .ActivityResult(step => step.Response));
```

This supports scalar parameters and typed DTO results. Without
`ActivityParameters`, parameters are an object containing the declared input
property names. Without `ActivityResult`, the primitive receives a dictionary of
declared outputs. Typed routed steps always use their declared output properties.

## Use Hub operations

Use `HubWorkflowClient.StartAsync`, `PublishEventAsync`, and `ChangeStatusAsync`.
The typed client preserves CLR values in object-valued inputs and events.
`HubRestClient` also exposes raw JSON operations. Raw JSON events retain JSON value
types. Use the typed client when an unchanged mapping casts event data to a DTO.

Do not start `IWorkflowHost` or call legacy workflow start, event, or controller
APIs. Runtime registration removes legacy background consumers. It reuses upstream
builders, registry, pointer factory, executor, result processor, cancellation,
middleware, and error handlers without changing upstream source.

## Recover durable progression

One executor iteration produces a native commit containing the snapshot,
consumed inbox IDs, event subscriptions, live activity identities, dispatches,
next wake deadline, and history. Hub commits all effects and acknowledges the task
in one transaction. Worker identity, lease epoch, an unexpired lease, and expected
workflow revision fence the commit. Identical replays return the original
acknowledgement, even after later progress.
This also applies to exact protocol 2 and 3 retries after an operator disables
new affinity submissions. A changed request, owner or lease epoch cannot reuse
the receipt.
The initial task persists the genesis pointer before executing a user step.
Ordinary step retries therefore retain the pointer identity after a lost commit.

Send `__native_workflow__` results to `/api/hub/workflows/{id}/native-commits`
and sequential `__workflow__` results to `/api/hub/workflows/{id}/transitions`.
The activity endpoint `/api/hub/tasks/{id}/complete` returns HTTP 409 for
either processor task and leaves the lease available for the correct endpoint
until its deadline.

Activity completion writes an inbox result without changing the snapshot revision.
An event arriving during execution cannot invalidate or erase a result. After
acknowledgement, a commit checks unread inbox rows and creates another task when
needed. A partial unique index permits one active native workflow task per run.

Event publication and subscription commits share a short transaction-level event
lane per Hub. Events published before subscription registration remain available.
Each pointer receives a source event once. Repeated waits can consume later events.
Parallel pointers have separate subscriptions and dispatch identities.
The embedded scheduler reconciles future-effective events and exhausted activity
transport attempts. Sleep and retry deadlines use durable Hub timers.
Publishing a future event alone does not schedule a processor turn. The scheduler
matches it once it becomes due. Both native and sequential timer firings contribute
to the fired counter and lag histogram after the transaction commits.

Suspension retains dispatch intent and inbox results. Claims pause until resume.
Pointer cancellation fences outstanding activity leases and releases permits.
Native processors send the dispatch keys removed in an iteration as `obsoleteDispatches`.
The Hub uses consumed activity inbox entries to exclude finished dispatches and revokes
all remaining queued or leased keys and closes their attempts in the snapshot commit.
An empty batch skips cancellation SQL. Commits without the batch use `activeDispatches`
for full reconciliation, and the processor continues sending that list to support older Hubs.
Complete or terminated workflows retire outstanding tasks and timers.

Workers renew leases and cancel execution on renewal failure or local lease
expiry. Completion transport retries resend the frozen result until acknowledged,
fenced, or cancelled. They do not rerun a successful body while retaining its lease.
Business failures enter the inbox and are thrown inside native execution, leaving
`.OnError(...)`, retries, suspension, and compensation authoritative.

### Processor retry exhaustion

When the last processor attempt fails or its lease expires, the Hub marks the
task dead and records `WorkflowTaskExhausted` in the same transaction. A native
workflow becomes `Suspended` and retains its snapshot and unread inbox. A
sequential remote workflow becomes `Failed`. The journal includes the task
identity, attempt count, epoch and failure reason. Activity retries continue to
use their own delivery and workflow error handling.

For a suspended native run, inspect the last error and history, correct the
cause and reconcile uncertain external effects. Resume through the native
status API with `Runnable` and a fresh idempotency key. Retry that same command
with the same key if its response is lost.

Upgrading leaves previously dead processor tasks unchanged. To investigate an
older active run, set the psql variable `workflow_id` to its UUID and inspect
the following read-only result alongside its history.

```sql
SELECT w.execution_mode, w.revision, w.native_status, w.waiting_for,
       t.id, t.task_type, t.state, t.attempts, t.max_attempts,
       t.request_key, t.last_error, t.updated_at
FROM wfc_scale.hub_workflow w
JOIN wfc_scale.hub_task t ON t.workflow_id = w.id AND t.hub_id = w.hub_id
WHERE w.id = :'workflow_id'::uuid AND w.state IN (0, 1)
  AND t.task_type IN ('__workflow__', '__native_workflow__')
ORDER BY t.sequence DESC
LIMIT 10;
```

For a sequential run, verify the most recent dead processor task has exhausted
its attempts, its key matches `wf:<workflow UUID without hyphens>:r:<current revision>`,
and the run has no pending wait or newer work. Older native processor tasks
lack a revision key. Check for status changes, cancellation, subsequent commits
and outstanding work before considering manual recovery. A dead task alone
does not establish that a run is stuck.

External effects remain at least once. `__hubContext.dispatchKey` and the pointer
ID stay stable across transport retries and lease takeover. Use these identities
for downstream idempotency. A native workflow retry creates a new dispatch.
Cancellation cannot undo an external effect that already happened.

## Deploy without changing existing runs

Apply migrations in order through `035_hub_ready_notifications.sql`, matching
the current Compose and development scripts, which skip retired index-only
migrations 023 and 025–027. Run 031 with autocommit, outside a transaction block;
see [task index cleanup](current-runtime.md#task-index-cleanup). Migration 012 adds
native state, inbox/subscription/event tables, dispatch identities, and history
fields. It preserves existing rows and the inline and remote sequential modes.
Enable `WFC_HUB_PUSH_ENABLED=true` on the Hub and native hosts. Configure matching and reachable owner URLs as described in [current runtime](current-runtime.md#standard-development-deployment).
Older Gateway binaries do not understand native task completion and inbox delivery.

The onboarding sample publishes native **v3 and v4** workflow definitions and
runs workflow and activity tasks in `WorkflowCore.Provisioner.Host`. The library
also provides the v1 sequential adapters for explicit compatibility deployments.

Workflow definitions and step bodies live in the separate
`WorkflowCore.Provisioner.Workflows` assembly. Keep operational policy and worker
configuration in the Host: editing those settings no longer changes the assembly
fingerprint of executable workflow code. Fingerprints are informational and do
not restrict registration or execution. Capacity declarations are initial defaults; use the
[revision-checked operator API](activity-policy-update.md) for live limits.

Registrations contain application assembly fingerprints and property contracts.
Publishing again under the same identity and version updates the current metadata
and activity contract. A changed build ID does not block provisioner startup.
Developers own backward compatibility with existing snapshots and activity payloads.
For breaking changes, introduce a new version in code and keep earlier versions
registered until their runs finish. Existing runs retain their version and durable
state; registration never restarts them or migrates their snapshots.

Workflow claims advertise definition/version capabilities, so a host cannot claim
a version it has not registered. The current onboarding sample registers v3/v4 definitions, so unfinished
v1/v2 runs require application code that registers those versions. No exact binary
match is enforced. Preserve the PostgreSQL volume when redeploying.

Current registration metadata is updated in place. Drift detection and audit
presentation can use this metadata without gating registration or execution.

Compose starts `provisioner` with `WORKFLOW_WORKERS` and `ACTIVITY_WORKERS`.
The Provisioner is the workflow processor and the activity worker.
`--register-only` publishes metadata and exits before claiming work.
`WFC_HUB_URL`, `WFC_HUB_AUTH_TOKEN`, and the local-development
`WFC_HUB_ALLOW_INSECURE_HTTP` configure transport. Only Hub receives `WFC_PG`.

Native history exposes execution pointer, predecessor, scope, and workflow retry
attempt. Activity trace rows retain task, dispatch, pointer, and lease epoch, so
repeated definition steps stay separate. The monitor shows the native snapshot
and status and pairs timer windows by timer identity.

## Verify behavior

Build the scaling solution and run the PostgreSQL tests with `WFC_TEST_PG` and
migrations through 013. Tests compare identical definitions under the adapter and
upstream executor: mappings, inline steps, branches, loops, `ForEach`, parallel
joins, delays, schedules, recurrence, events, retries, cancellation, and saga
compensation. Routed tests cover typed and scalar inputs/results, boxed values,
FIFO admission, duplicate results, and recovery after recreating application services.

Database tests exercise publication/commit races, event-before-subscription,
events during execution, repeated waits, future events, competing timer scanners,
stale owners, lease takeover, status fencing, suspension, and cancelled work.
A real HTTP fault-injection test verifies that completion outages resend a frozen
result without executing the body again.

Existing legacy queue tests assume synchronized application/database clocks and
an isolated work ledger. Database tests require a real database. Tests that return
early when `WFC_TEST_PG` is unset do not prove database behavior.

Run the process recovery smoke after a Release build:

```powershell
$env:WFC_TEST_PG = 'Host=localhost;Database=workflow;Username=workflow;Password=...'
$env:WFC_HUB_AUTH_TOKEN = 'a-development-token-with-at-least-24-characters'
pwsh -NoProfile -File scripts/test-hub-native.ps1 -ManageHosts -ApiUrl http://127.0.0.1:5102
```

The script publishes metadata, verifies native v3 mapped data,
force-kills both processes during a durable wait, restarts them, and checks step
and attempt history. It never resets the database. Omit `-ManageHosts` to check
an existing combined deployment without restarting it.

Run `corepack pnpm run check-types`, `corepack pnpm run test:topology`, and `corepack pnpm run build` from
`scaling/monitor` for monitoring changes.

## Boundaries

`SubWorkflowStepBody` is unimplemented upstream and is rejected at registration.
The adapter preserves implemented executor semantics for the tested scenarios.
These checks are not production certification or proof for every custom serializer,
middleware, or external integration.

Snapshots accept registered application types and supported value/container types.
Snapshots are limited to 4 MiB. Individual activity payloads/results and event
payloads are limited to 64 KiB. Keep workflow IDs/versions unique within a host's
upstream registry. Arbitrary CLR type loading is rejected.

Production authentication, tenant isolation, operator dead-letter workflows,
live cross-version migration, and multi-region operation remain outside this change.
