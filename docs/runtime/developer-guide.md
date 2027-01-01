# Distributed runtime development guide

> Audience: developers joining the distributed Workflow Core project, from their first local run to their first runtime change.
>
> Scope: native Hub runtime on master at ed9acebc161ba7c841544a089816168a53b4f11b. The selected path is partition-owned candidate matching, PostgreSQL-fenced admission and multiplexed SSE delivery. Do not assume that a feature on an experiment branch is on master. Source, migrations and tests take precedence over older design documents.

## Learning path

| Day | Outcome | Exercise |
| --- | --- | --- |
| Day 1 — understand and run | Explain the durable data model, identify the Hub and processor responsibilities, trace one workflow from submission to completion | Run the local stack, submit a sample workload, inspect one run and its tasks |
| Day 2 — change and validate | Locate the code for scheduling, matching, admission, execution and recovery; understand which invariants must survive a change | Pick a small change, add a regression test, run the isolated database tests and smoke workload |

Read this guide in order once, then use the [change map](#day-2--make-a-safe-change) as a reference. The [native authoring guide](hub-native-fluent-runtime.md) covers the application-facing API; the [architecture guide](current-runtime.md) provides additional design history. Some historical configuration, migration and policy descriptions in those documents predate the current implementation.

## Day 1 — understand the runtime

### 1. Repository and component map

| Location | Responsibility |
| --- | --- |
| [src/](../../src/) | Upstream Workflow Core engine, fluent builder, execution pointers and step execution |
| [WorkflowCore.Hub.Server](../../src/runtime/WorkflowCore.Hub.Server/) | Hub composition root |
| [WorkflowCore.Hub.Gateway](../../src/runtime/WorkflowCore.Hub.Gateway/) | HTTP endpoints, matching ownership, candidate acquisition, SSE sessions and notification listeners |
| [WorkflowCore.Hub](../../src/runtime/WorkflowCore.Hub/) | Durable task/workflow stores, candidate reader and registry, timer store, contracts |
| [WorkflowCore.Hub.Scheduling](../../src/runtime/WorkflowCore.Hub.Scheduling/) | Internal Hub scheduler |
| [WorkflowCore.RemoteExecution](../../sdk/dotnet/src/WorkflowCore.RemoteExecution/) | Native workflow decisions, typed activity execution, processor capacity, transport integration |
| [WorkflowCore.Hub.Client](../../sdk/dotnet/src/WorkflowCore.Hub.Client/) | Hub REST client |
| [WorkflowCore.Hub.Management](../../src/runtime/WorkflowCore.Hub.Management/) | Definition catalog and monitoring read models |
| [WorkflowCore.Hub.Telemetry](../../src/runtime/WorkflowCore.Hub.Telemetry/) | OpenTelemetry integration |
| [sql/](../../migrations/) | golang-migrate golden schema and down migration |
| [tests/](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/) | Distributed runtime, integration and correctness tests |
| [observability/](../../deploy/observability/) | Compose, dashboards and local dependencies |
| [monitor/](../../monitor/) | Workflow monitoring UI |

Start at [HubGatewayEndpoints.cs](../../src/runtime/WorkflowCore.Hub.Gateway/HubGatewayEndpoints.cs) for service registration and the shared HTTP route group. Each gateway feature owns its route mappings and supporting code.

| Gateway feature | Responsibility |
| --- | --- |
| [Registrations](../../src/runtime/WorkflowCore.Hub.Gateway/Registrations/) | Workflow definition and activity registration |
| [Workflows](../../src/runtime/WorkflowCore.Hub.Gateway/Workflows/) | Workflow lifecycle, runtime state, and history |
| [Tasks](../../src/runtime/WorkflowCore.Hub.Gateway/Tasks/) | Enqueue, heartbeat, completion, and failure |
| [Workers](../../src/runtime/WorkflowCore.Hub.Gateway/Workers/) | Worker claims, SSE and gRPC transports, and session diagnostics |
| [Matching](../../src/runtime/WorkflowCore.Hub.Gateway/Matching/) | Matching ownership, candidate acquisition, and claim dispatch |
| [Connectivity](../../src/runtime/WorkflowCore.Hub.Gateway/Connectivity/) | Routing and gRPC calls between Hub peers |
| [Readiness](../../src/runtime/WorkflowCore.Hub.Gateway/Readiness/) | Worker wakeups and PostgreSQL notifications |
| [Operations](../../src/runtime/WorkflowCore.Hub.Gateway/Operations/) | Operational diagnostics and metric sampling |

The old direct-database [DistributedWorkPump](../../src/runtime/WorkflowCore.Scaling.PostgreSQL/DistributedWorkPump.cs) is a different runtime. Do not use it to explain the native Hub assignment flow or run it against the same state.

```mermaid
flowchart LR
    C[Client] -->|Start / event| H[Hub Gateway]
    H --> DB[(PostgreSQL)]
    S[Embedded scheduler] -->|Due work| DB
    DB -->|Candidate pages| M[Partition matching owner]
    DB -.->|Readiness signal| M
    P[Processor] -->|Capabilities and credits| M
    M --> A[Admission]
    A -->|Fenced claim transaction| DB
    A -->|Committed assignment only| M
    M -->|Multiplexed SSE| P
    P -->|Heartbeat / result / native commit| H
```

**Authority:** PostgreSQL owns durable state. A matching owner owns advisory, in-memory candidates and demand for its current generation. The processor owns local execution slots and executes business code. The scheduler makes durable work eligible; it does not assign workers. Hub never needs to load the application workflow assemblies.

### 2. Workflow data structures

Start with [HubNativeContracts.cs](../../src/runtime/WorkflowCore.Hub/HubNativeContracts.cs), [HubTaskStore.cs](../../src/runtime/WorkflowCore.Hub/HubTaskStore.cs) and the [golden schema](../../migrations/001_initial_schema.up.sql).

| Concept | Meaning / durable representation |
| --- | --- |
| Hub, definition ID, version | Application namespace and registered executable definition identity; a run retains its definition version |
| Workflow instance | One execution of a definition; hub_workflow contains durable run state and native snapshot |
| Snapshot | Serialized workflow state, including data and execution pointers; opaque to the Hub |
| Revision | Optimistic state version for a native commit; not a task lease epoch |
| Step ID | Definition-level step identity; may repeat across loop iterations |
| Execution pointer ID | Runtime occurrence of a step, useful for joins, waits and tracing |
| Task ID | Durable unit of runnable work, stored in hub_task |
| Native workflow task | A task of type __native_workflow__ that advances the workflow snapshot |
| Activity task | Independently leased work for an application handler; input/output use a declared contract |
| Dispatch key | Stable identity for one native activity dispatch; not the same as the task epoch or business retry |
| Inbox | hub_native_inbox: durable activity results and event messages consumed by the native executor |
| Subscription | hub_native_subscription: pointer-scoped event wait |
| Event | hub_native_event: published event with idempotency and effective time |
| Timer | hub_timer: durable wake deadline, optionally tied to a pointer |
| Attempt and history | hub_task_attempt and hub_workflow_event: lease outcomes and workflow progression, respectively |
| Task partition | Persisted routing value, immutable without a versioned migration |
| Task owner / epoch / lease_until | Current fenced authority to execute and submit a task result |

```mermaid
erDiagram
    HUB_WORKFLOW ||--o{ HUB_TASK : schedules
    HUB_WORKFLOW ||--o{ HUB_NATIVE_INBOX : receives
    HUB_WORKFLOW ||--o{ HUB_NATIVE_SUBSCRIPTION : waits
    HUB_WORKFLOW ||--o{ HUB_TIMER : wakes
    HUB_WORKFLOW ||--o{ HUB_WORKFLOW_EVENT : records
    HUB_TASK ||--o{ HUB_TASK_ATTEMPT : leases
    HUB_TASK ||--o{ HUB_TASK_CONSTRAINT : compatibility
```

This is a conceptual relationship diagram, not a complete physical schema; standalone tasks may not have a workflow. Read the migrations before changing constraints or indexes.

**Key invariants:** the partial unique index in migration 012 permits at most one queued/leased native workflow task per run; the dispatch uniqueness index prevents duplicate dispatch identities within a run. Inbox uniqueness is scoped by workflow, pointer, kind and source key. Do not use a definition step ID as the sole identity of a running activity. Distinguish task transport retry, native workflow retry and a duplicate result submission.

The C# protocol record HubNativeCommit carries task identity, worker/epoch, expected revision, snapshot, status, runnable flag, wake deadline, consumed inbox IDs, subscriptions, activity dispatches and history. These effects must be committed together with task acknowledgement. See [HubNativeWorkflowStore.CommitAsync / CommitWithRoutingAsync](../../src/runtime/WorkflowCore.Hub/HubNativeWorkflowStore.cs).

### 3. Workflow creation and scheduling — when can work run?

Scheduling means making durable work available now or at a future deadline. It is independent of processor availability.

- The client submits a workflow through HubWorkflowClient / HubRestClient. HubWorkflowStore.StartAsync persists the run and initial work according to its registered runtime mode.
- The native executor computes the next workflow state, dispatches and wake deadline; the Hub transaction persists the resulting work.
- The embedded HubTimerSchedulerService periodically invokes HubTimerStore.FireDueAsync. The timer loop is a scan trigger, not the source of deadlines. Database locking coordinates competing scanners; timers survive process restarts.
- Native activity completion records an inbox message and can wake a workflow. Event publication, subscription registration, suspension/resumption and inbox reconciliation also influence eligibility.
- Ready tasks need not wait for a scheduler tick if the transaction already makes them ready. Notifications accelerate discovery, but a missing notification cannot permanently lose work.

Read: [HubWorkflowClient](../../sdk/dotnet/src/WorkflowCore.RemoteExecution/HubWorkflowClient.cs), [HubWorkflowStore](../../src/runtime/WorkflowCore.Hub/HubWorkflowStore.cs), [HubNativeWorkflowStore](../../src/runtime/WorkflowCore.Hub/HubNativeWorkflowStore.cs), [HubSchedulingExtensions](../../src/runtime/WorkflowCore.Hub.Scheduling/HubSchedulingExtensions.cs), [HubTimerStore](../../src/runtime/WorkflowCore.Hub/HubTimerStore.cs).

Tests: [HubRemoteSchedulerTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubRemoteSchedulerTests.cs), [HubNativeRuntimeTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeRuntimeTests.cs), [HubNativeEventLaneTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeEventLaneTests.cs).

Review question: If no processor is online when a timer fires, where does the work live? Answer: in PostgreSQL; processor demand is not needed to persist eligibility.

### 4. Routing and matching ownership — who coordinates the work?

[HubPartitionRouter.ForWorkflow](../../src/runtime/WorkflowCore.Hub/HubTaskRoute.cs) deterministically maps a workflow ID to a persisted task partition. The matching shard is a separate grouping of task partitions (partition_id modulo matching partition count). Candidate topology requires a count dividing 64. Changing matching shard count is not equivalent to rehashing durable workflow partitions.

[HubMatchingOwnership](../../src/runtime/WorkflowCore.Hub.Gateway/Matching/HubMatchingOwnership.cs) and [HubMatchingPartitionLeaseStore](../../src/runtime/WorkflowCore.Hub/HubMatchingPartitionLeaseStore.cs) coordinate the current matching owner and its epoch. A new generation must rebuild advisory candidates; an old generation must not admit new work.

Matching ownership is not execution ownership. One matching partition can have multiple concurrent task leases on different processors. A matching owner failover does not itself transfer or invalidate every already-committed task lease. Region/node affinity is not implied by this routing mechanism.

Tests: [HubPartitionRoutingTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubPartitionRoutingTests.cs), [HubMatchingPartitionTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubMatchingPartitionTests.cs), [HubMatchingOwnershipTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubMatchingOwnershipTests.cs).

### 5. Candidate discovery and matching — which processor is eligible?

The candidate reader and registry separate discovery from worker demand.

1. [HubCandidateReader](../../src/runtime/WorkflowCore.Hub/HubCandidateReader.cs) reads bounded indexed pages (Ready, ReadyDue, Expired), including identity, routing, epoch and workflow metadata. It captures a horizon and uses cursors, rather than loading an unbounded queue.
2. [HubPartitionCandidateRegistry](../../src/runtime/WorkflowCore.Hub/HubPartitionCandidateRegistry.cs) maintains bounded generation-scoped entries, credits, reservations, recovery and uncertainty bookkeeping.
3. [HubCandidateAcquisition](../../src/runtime/WorkflowCore.Hub.Gateway/Matching/HubCandidateAcquisition.cs) connects worker demand to the registry and drives claim admission. Each candidate-credit reservation is advisory until PostgreSQL commits.
4. A processor advertises task type/version or workflow definition/version capability plus available capacity. Match compatible work and credits without consuming the same local credit twice. A candidate observed earlier may be stale by claim time.

Readiness signaling: the [notification listener](../../src/runtime/WorkflowCore.Hub.Gateway/Readiness/PostgresHubNotificationListener.cs) and [dispatcher](../../src/runtime/WorkflowCore.Hub.Gateway/Readiness/PostgresHubNotificationDispatcher.cs) provide wakeups. The golden baseline includes bounded shard signals and excludes the retired row-level exact-ID producer. The explicit legacy outbox path is retained. Do not treat an old exact-ID feature flag or helper method as proof that this producer still runs. Indexed reconciliation remains necessary after missed signals, due-time passage and owner takeover.

Matching prioritizes eligible candidates within available observations. Sequence ordering is not a universal strict FIFO or external completion guarantee. Capability filtering is repeated at admission. Do not add a matching-only filter for a correctness-critical rule.

Tests: [HubCandidateReaderTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateReaderTests.cs), [HubPartitionCandidateRegistryTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubPartitionCandidateRegistryTests.cs), [HubCandidateAcquisitionRuntimeTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateAcquisitionRuntimeTests.cs), [HubCandidateRecoveryLatencyTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateRecoveryLatencyTests.cs).

### 6. Admission and claim — may this processor execute now?

Admission is the authoritative durability boundary. A match is a proposal, a reservation is local bookkeeping, and a committed claim is a task lease. Do not use these terms interchangeably.

```mermaid
sequenceDiagram
    participant M as Matching owner
    participant A as HubTaskStore
    participant DB as PostgreSQL
    participant P as Processor
    M->>A: Candidate IDs, observed epochs, worker capabilities, owner fence
    A->>DB: Begin, lock and revalidate
    alt Eligible and owner valid
        A->>DB: Write lease epoch, owner, deadline, attempt/history
        A->>DB: Commit
        A-->>M: Confirmed lease
        M-->>P: Assignment over SSE
    else Unavailable / deferred / owner lost
        A-->>M: No executable assignment
    else Commit acknowledgement uncertain
        A-->>M: CommitOutcomeUnknown
        M->>DB: Reconcile exact task/worker/epoch
    end
```

Start with [HubTaskStore](../../src/runtime/WorkflowCore.Hub/HubTaskStore.cs): ClaimAsync, ClaimCandidateAsync, ClaimCandidateBatchAsync, CandidateBatchAdmissionSql and lease reconciliation methods. Candidate claims validate the owner fence, task eligibility, observed epoch and capabilities in PostgreSQL, using row locks and SKIP LOCKED where appropriate. The committed lease includes task ID, epoch, attempts and deadline.

The claim gate bounds database admission concurrency separately from worker slots and candidate buffer limits. AdmissionDeferred is a backpressure outcome, not proof that the queue is empty. Handle Leased, Unavailable, AdmissionDeferred, OwnerLost and CommitOutcomeUnknown distinctly. A tentative lease must not be delivered before a durable lookup confirms it.

The golden schema defines the admission descriptor: 0 unknown/compatibility, 1 proven unconstrained, even values permit flags. It explicitly cuts over new writers away from business-key concurrency policies; residual constraints must not be bypassed by a cached unconstrained descriptor. Do not implement new resource/FIFO features by relying on old registration examples.

Tests: [HubCandidateAdmissionTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateAdmissionTests.cs), [HubClaimCandidateTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubClaimCandidateTests.cs), [HubCandidateConcurrentAdmissionTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateConcurrentAdmissionTests.cs), [HubUnconstrainedBatchClaimTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubUnconstrainedBatchClaimTests.cs), [HubCandidateBackpressureTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubCandidateBackpressureTests.cs).

### 7. Processor connectivity, capacity and execution

Read [HubMultiplexedPushEndpoints](../../src/runtime/WorkflowCore.Hub.Gateway/Workers/HubMultiplexedPushEndpoints.cs), [HubMultiplexedPush](../../src/runtime/WorkflowCore.Hub.Gateway/Workers/HubMultiplexedPush.cs), [HubPushProcessor](../../sdk/dotnet/src/WorkflowCore.RemoteExecution/HubPushProcessor.cs), [HubRuntimeWorkers](../../sdk/dotnet/src/WorkflowCore.RemoteExecution/HubRuntimeWorkers.cs) and [HubNativeExecutor](../../sdk/dotnet/src/WorkflowCore.RemoteExecution/HubNativeExecutor.cs).

The selected master path uses multiplexed SSE for assignments per reachable owner, with HTTP operations for session/grant control, heartbeat and results. Owner discovery and trusted addresses restrict direct transport targets. Workflow slots and activity slots are independent; a waiting workflow is not a permanently occupied processor slot. Grants reserve capacity across shards and uncertain outcomes must remain accounted for. A restart creates a fresh processor incarnation, not a continuation of old in-memory grants.

HubNativeExecutor.ExecuteAsync loads the native state, executes a decision iteration using registered workflow code, and produces HubNativeCommit. Registered activity steps produce durable dispatches; ExecuteActivityAsync runs their typed handler separately. HubSnapshotCodec and HubWorkflowRegistration manage serialization and registration contracts. Business payloads belong to the application; Hub persists opaque native state rather than evaluating its expressions.

Heartbeat: HubRuntimeWorkers.Heartbeat currently cancels execution on an unsuccessful response or exception, and uses a conservative local deadline after renewal. This is a limitation on master, not a requirement to cancel valid leases on every transient outage in future designs. Any change must preserve cancellation on actual fencing/expiry, use a safe lease deadline and avoid accepting a stale result. Do not equate a dropped SSE connection with definitive task lease loss.

Tests: [HubMultiplexedPushTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubMultiplexedPushTests.cs), [HubPushProcessorTransportTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubPushProcessorTransportTests.cs), [HubNativeExecutionTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeExecutionTests.cs), [HubNativeTransportTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeTransportTests.cs).

### 8. Completion, progression, retry and recovery

```mermaid
sequenceDiagram
    participant P as Processor
    participant H as Hub
    participant D as PostgreSQL
    P->>H: Native commit with lease and expected revision
    H->>D: Validate and atomically persist dispatch + snapshot + history
    D-->>H: Commit
    H-->>P: Acknowledgement
    Note over P,D: Another processor may claim the activity
    P->>H: Fenced activity result
    H->>D: Persist inbox result, acknowledge task, wake run
    D-->>H: Commit
    Note over P,D: Next native decision consumes inbox
```

[HubTaskEndpoints](../../src/runtime/WorkflowCore.Hub.Gateway/Tasks/HubTaskEndpoints.cs) routes completion by task kind. HubNativeWorkflowStore.CommitWithRoutingAsync validates the native workflow commit. CompleteActivityAsync / CompleteActivitiesBatchAsync persist native results and wake work; activity completion need not advance the workflow snapshot revision. Preserve the atomic boundary between inbox, wakeup and acknowledgement.

For durable recovery, compare these identities: matching owner epoch (admission authority), task epoch (execution authority), workflow revision (state update authority). Never substitute one for another. On lost commit acknowledgement, reconcile or retry the same frozen request; do not run a successful handler again merely because its result response was lost.

| Failure | Expected property / investigation |
| --- | --- |
| Hub dies before claim commit | No assignment may escape an uncommitted transaction |
| Hub dies after claim commit before delivery | Durable lease remains; reconcile uncertain delivery or recover after expiry |
| Matching ownership moves | Old owner cannot admit; new generation rediscovers eligible work |
| Worker dies | Existing lease is recoverable on expiry; attempts are accounted for |
| Completion ACK lost | Retry/reconcile the same result or commit; stale epochs must not overwrite later progress |
| Timer/notification missed | Durable reconciliation discovers eligible work |
| External API succeeded before worker died | At-least-once effects; downstream idempotency/reconciliation is required |
| Business handler failure | Native error handling and workflow retry policy are distinct from task transport retry/dead-letter behavior |

External side effects are not exactly once. Use stable dispatch/pointer identity or a domain operation key; a new business retry may create a new dispatch. Do not use an epoch as the external idempotency key if the intended operation must survive lease takeover.

Tests: [HubNativeRoutedTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeRoutedTests.cs), [HubNativeCompletionBatchTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeCompletionBatchTests.cs), [HubNativeCompactReceiptTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubNativeCompactReceiptTests.cs), [HubPushBatchFailureTests](../../tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/HubPushBatchFailureTests.cs).

### 9. Day 1 lab — run and trace a workflow

Prerequisites: Docker with Compose, PowerShell (pwsh), Make and the repository's .NET SDK. Run from the repository root. Use disposable local credentials and an isolated development database; never run destructive commands against shared environments.

```bash
make obs-setup
# Edit deploy/observability/.env with local token/password values.
make ups-16
make obs-ps
make obs-test-light
```

The standard ups-16 preset starts 16 processors and the configured two-Hub development topology; obs-test-light submits 100 workflows with 10 VUs. For a smaller setup, ups-4 exists but does not inherit the same GOLDEN_TARGETS Makefile export block. Do not compare results from the two targets without inspecting resolved configuration. See [Makefile](../../Makefile) and [local operations](../../deploy/observability/README.md).

Use make obs-config to inspect resolved configuration locally (do not share secrets). Compose runs `golang-migrate` before the Hub and applies the single golden schema. The paired down migration is available for local development; databases created with the old numbered scripts are outside this fresh-install path.

Open the monitoring UI using the local operations guide. Pick a sample workflow ID and trace its definition/version, native workflow task, execution pointer, activity task, attempts, inbox consumption and terminal result. Use Grafana to check backlog, admission latency, execution latency and throughput. Record the workload and configuration with results.

Optional read-only SQL in the disposable database (replace the UUID with your run ID):

```sql
SELECT id, task_type, task_version, partition_id, state, sequence,
       epoch, attempts, due_at, lease_until, execution_pointer_id, dispatch_key
FROM wfc_scale.hub_task
WHERE workflow_id = '00000000-0000-0000-0000-000000000000'
ORDER BY sequence;

SELECT id, pointer_id, kind, consumed, created_at
FROM wfc_scale.hub_native_inbox
WHERE workflow_id = '00000000-0000-0000-0000-000000000000'
ORDER BY id;
```

Do not edit durable rows to make a workflow progress. Stop your isolated stack with make obs-down. make obs-clean removes volumes; use it only when deliberately discarding disposable data.

Day 1 exit criteria: explain which component schedules a task, which matches it, which authorizes execution, where the snapshot lives and why a worker crash does not lose the workflow.

## Day 2 — make a safe change

### 10. Change map

| Change | Start in | Required regression cases |
| --- | --- | --- |
| Workflow data / serialization | HubNativeContracts, HubSnapshotCodec, HubNativeExecutor, HubNativeWorkflowStore | Old snapshot/version compatibility, loops/parallel pointers, duplicate commit, stale revision |
| Timer / schedule | HubSchedulingExtensions, HubTimerStore, HubNativeWorkflowStore | Future deadline, two scanners, restart, suspend/resume, missed wake |
| Matching / capability / future affinity | HubCandidateReader, HubPartitionCandidateRegistry, HubCandidateAcquisition, HubTaskStore | Wrong capability, no eligible worker, credit accounting, owner takeover, stale candidate; authoritative recheck for hard constraints |
| Admission / SQL | HubTaskStore, SQL migrations | Two claimers, stale owner, expired task, deferred admission, uncertain commit, residual constraint |
| Transport / capacity | HubMultiplexedPush, HubPushProcessor, HubRuntimeWorkers | Disconnect before/after commit, duplicate assignment, lost response, worker shutdown, independent capacity |
| Completion / native state | HubGatewayEndpoints, HubNativeWorkflowStore, HubNativeExecutor | Duplicate completion, stale task epoch, concurrent inbox event, cancellation, revision fence |
| Observability | HubTelemetry, HubMetricsSampler, HubOpenTelemetryExtensions, monitor | Metric semantics, cardinality, no secrets, trace correlation, measurable overhead |

Before coding, write a short design note: the problem, authority boundary, invariant, affected data/contract, expected failure behavior, rollout and rollback, and test plan. Prefer changing one concern per PR. New flags must have a named default and explicit test coverage; do not silently turn experiment branches into the default architecture.

Example exercise: add a regression test proving that a candidate from an old ownership generation cannot be claimed after takeover. Locate the existing ownership and admission tests; arrange two owner generations, attempt admission with the stale fence and verify no executable assignment or new task lease was created. Follow with a valid owner claim to prove recovery. If existing tests already cover the exact case, choose a missing variation rather than duplicating it.

### 11. Testing and development loop

```bash
dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj
dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj --filter FullyQualifiedName~HubCandidateAdmissionTests
```

Set WFC_TEST_PG to an isolated PostgreSQL connection string and apply the same migration baseline as the checked-out code before running database integration tests. Some tests skip or return early when that variable is missing; a successful dotnet test without a database is not proof of persistence or failover behavior. Use the [distributed CI workflow](../../.github/workflows/distributed-runtime.yml) and [CI guide](ci-primary-architecture.md) for current setup.

For matching/ownership changes run the targeted database tests and make obs-matcher-failover (see [suite](../../tools/perf/hub-matching-failover-suite.ps1)). For transport changes inspect the [SSE E2E workflow](../../.github/workflows/workflow-hub-sse-push-e2e.yml) and [owner failover CI](../../.github/workflows/workflow-hub-candidate-sse-failover.yml). Exercise crash and graceful shutdown separately when relevant. Smoke-test the changed local stack; for performance-sensitive paths compare equivalent configurations, database state, workload, worker slots and versions. Run larger stress only after correctness gates pass.

### 12. Debugging by boundary

| Symptom | First checks |
| --- | --- |
| Workflow never starts | Registered definition/version, submission response, initial workflow/task transaction |
| Tasks become ready late | Due time, durable timer state, scheduler health and reconciliation |
| Ready backlog but idle workers | Hub and capability/version compatibility, shard ownership, candidate pages, free credits, SSE connectivity |
| Matches but few claims | Admission deferrals, pool saturation, SQL lock waits, stale observations, ownership fence |
| Claimed but not executing | Committed assignment delivery, grant accounting, uncertain outcome and worker-local slots |
| Activity finished but workflow not progressing | Completion status, task epoch, inbox row, native wakeup, expected revision |
| Duplicate external effect | Lease expiry/worker restart, stable operation key, downstream idempotency |
| High p95/p99 | Separate ready wait, claim, delivery, execution and completion; compare queue depth and DB resource usage |

Use the [operations dashboard guide](operations-dashboard.md) and [HubTelemetry](../../src/runtime/WorkflowCore.Hub/HubTelemetry.cs) for exact metric names and semantics. Trace one workflow through its workflow ID, task ID, pointer/dispatch identity and lease epoch. Do not label Prometheus metrics with unbounded workflow IDs; use traces or controlled logs for per-run diagnosis. Avoid logging sensitive payloads and auth tokens.

### 13. Pull request checklist

- [ ] The change is based on master and documents any experiment flags separately.
- [ ] The relevant state/ownership/admission invariants are identified.
- [ ] The regression test reproduces the issue and covers failure or concurrency where relevant.
- [ ] PostgreSQL-backed tests really ran if durable behavior changed.
- [ ] Migration compatibility, indexes, query plan and rollout/rollback are considered where applicable.
- [ ] Correctness and failover are evaluated before throughput optimization.
- [ ] Performance comparison uses equivalent configuration and records workload, throughput and latency if relevant.
- [ ] Logs/metrics and this guide are updated when the runtime contract changes.

Day 2 exit criteria: explain the change's authority boundary, locate its code and tests, demonstrate a focused regression test and state which broader checks still need to run.

## Keeping this guide current

Update it in the same PR that changes a runtime contract, default path or migration baseline. Treat historical plans and benchmarks as evidence of those revisions only. For a future transport, affinity, state-owner or admission design, document the actual selected behavior only after it lands on master; keep proposal documents separate.
