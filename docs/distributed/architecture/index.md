# Architecture: Hub-native execution

The current distributed runtime uses **partition-owned, in-memory candidate matching**, committed PostgreSQL task leases, distributed dual-stream gRPC assignment/execution and atomic direct continuation.

[![Golden distributed gRPC architecture: remote processors, TLS passthrough, two active-active Hubs, PostgreSQL and observability](../../assets/architecture/golden-topology.png)](../../assets/architecture/golden-topology.png)

*Click the diagram to open the full-resolution PNG.*

## End-to-end fast-path waterfall

[![Fast-path workflow runtime waterfall: start, matching-owner claim, execution, atomic activity completion, direct continuation or normal fallback](../../assets/architecture/fast-path-waterfall.png)](../../assets/architecture/fast-path-waterfall.png)

*Click to open the full-resolution PNG. The matching owner claims tasks; the processor executes only committed leases.*

## Who owns what?

| Component | Authority | Important boundary |
| --- | --- | --- |
| PostgreSQL primary | Task state, workflow revisions, lease owner/epoch, retry attempts, durable history | **All** writable Hub replicas must use the same authority |
| Matching owner | Cached candidates, connected worker credits, owner-generation routing | Candidate cache and notifications are advisory |
| Hub REST Gateway | Management, admission, commit endpoints, authorization boundary | Does not execute business workflow C# |
| Native Provisioner / processor | Versioned workflow definitions, step bodies, routed activity code, downstream idempotency | No database credentials |
| Embedded scheduler | Durable timers, retries and readiness | Not the worker matching authority |

## Distributed offboarding trace (historical SSE comparison)

The trace below intentionally preserves the owner-directed SSE protocol as a comparison control. The golden path routes equivalent grants and commits through one public connectivity endpoint, uses two duplex RPCs and can return a direct continuation in an activity completion ACK. See [matching and leases](matching-and-leases.md) for the current flow.

The start and assignment phases use the repository's `offboarding/tenant-offboarding-fast` v1 sample with candidate matching and multiplexed SSE enabled. Two tenant runs, `W-A` and `W-B`, land in the same bucket. The processor offers two free workflow slots to a recently active shard in one grant. An idle shard starts with a one-credit probe.

After validation, the trace extends `W-A` with a human approval task and a five-minute grace period before access is revoked and resources are removed. The approval app owns the human task. The workflow uses `WaitFor` for approval and `Delay` for the grace period.

```mermaid
sequenceDiagram
    participant C as Client / approval app
    participant G as Hub REST gateway
    participant S as Hub scheduler
    participant P as PostgreSQL
    participant O as Hub shard owner
    participant W as Offboarding processor

    Note over G,W: Prepare the processor
    W->>G: Publish the offboarding v1 definition<br/>and discover the shard owner
    W->>O: POST /sessions<br/>Register workflow slots and supported versions
    W->>O: GET /sessions/{id}/events<br/>Open the SSE stream
    W->>O: PUT /sessions/{id}/grants<br/>Offer two workflow credits for this shard and owner epoch

    Note over C,P: Trigger and persist
    C->>G: POST /api/hub/workflows<br/>Start W-A and W-B in separate requests
    G->>P: Per start, commit hub_workflow, a Ready<br/>__native_workflow__ task, and WorkflowStarted
    par HTTP acknowledgement
        G-->>C: 202 Accepted with workflow ID
    and Readiness signal
        P-->>O: Committed NOTIFY<br/>wfc_hub_matching_ready for offboarding, bucket 17
    end

    Note over P,O: Discover, match, and claim
    O->>P: Read a bounded indexed page of ready candidates<br/>for the signaled bucket
    P-->>O: Return candidate IDs and routing metadata
    O->>O: Match T-A0 and T-B0 to two credits<br/>using task type/version and workflow definition/version
    O->>P: Batch claim the selected task IDs<br/>Recheck shard ownership and task eligibility
    P-->>O: Commit leases and task epochs<br/>Record WorkflowTaskClaimed

    Note over G,W: Assign, execute, and commit
    O-->>W: SSE grant.result with both committed leases
    W->>G: GET /workflows/{id}/native-runtime
    G->>P: Load workflow state
    G-->>W: Return persisted input or snapshot
    W->>W: Run one workflow turn per assignment
    W->>G: POST /workflows/{id}/native-commits<br/>Send task ID, lease owner, epoch, and expected revision
    G->>P: Commit snapshot and history, complete the task,<br/>and queue the next turn if the workflow is runnable
    P-->>G: Commit acknowledged
    G-->>W: Acknowledge the turn so the slot can be offered again

    Note over C,W: Human approval halts W-A after validation
    O-->>W: Deliver the leased approval-wait turn over SSE
    W->>G: Commit WaitFor(OffboardingApproved, tenant-A)
    G->>P: Save the snapshot and event subscription<br/>and complete the current task
    Note over P,W: W-A waits with zero workflow slots occupied
    C->>G: Approver clicks Approve<br/>POST /api/hub/hubs/offboarding/events
    G->>P: Store the event, match tenant-A's subscription,<br/>write the workflow inbox, and enqueue a Ready task
    P-->>O: Committed readiness NOTIFY
    O->>P: Discover and claim with a compatible workflow credit
    P-->>O: Committed continuation lease
    O-->>W: SSE grant.result resumes W-A

    Note over G,W: Schedule and fire the five-minute delay
    W->>W: Apply the approval and reach Delay in subsequent turns
    W->>G: Commit the delayed pointer and its wake-up deadline
    G->>P: Save hub_timer.due_at and TimerScheduled<br/>and complete the current task
    Note over P,W: W-A waits with zero workflow slots occupied
    S->>P: On a scheduler tick, read a bounded batch<br/>of pending timers whose due_at has passed
    S->>P: Lock and recheck the workflow and timer<br/>Mark Fired, record TimerFired, and enqueue a Ready task
    P-->>O: Committed readiness NOTIFY
    O->>P: Discover and claim with a compatible workflow credit
    P-->>O: Committed continuation lease
    O-->>W: SSE grant.result resumes W-A
    W->>W: Continue past Delay, then revoke access<br/>and remove resources in subsequent turns
    W->>G: Submit the final native commit
    G->>P: Persist final state and mark W-A Complete
```

The PostgreSQL notification is a bucket-level readiness hint. The owner discovers candidate rows with bounded, indexed reads, and periodic reconciliation recovers work after a missed hint. The in-memory match is provisional until PostgreSQL commits the lease.

In the checked-in sample, the first turn initializes the execution pointer, and later turns run the three local steps in order. In the extended trace, **the approval event** makes the workflow ready after the human task, and **the embedded scheduler** makes it ready after the timer deadline. Both continuations use a `__native_workflow__` task and wait for a compatible workflow credit.

## Main invariants

- Every claimed task is fenced by the PostgreSQL lease owner and epoch.
- Matching ownership is fenced separately by partition-owner generation.
- Only **committed leases** are delivered; gRPC is the golden transport, SSE is a comparison control.
- Lost notifications trigger bounded PostgreSQL reconciliation; they do not lose authoritative work.
- Workflow-native snapshot commits, dispatch history and inbox transitions remain atomic.
- External effects are **at least once**; use dispatch identity / downstream idempotency.

## Architecture versus historical experiments

The repository also retains investigations of earlier matching paths, FIFO/resource policies and direct-PostgreSQL workers. Those are useful research evidence, but the current primary path is described in [the canonical runtime document](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/current-runtime.md), not older benchmark proposals.

Continue with [matching and leases](matching-and-leases.md) or [two-Hub deployment](../tutorials/day-2-multi-hub.md).
