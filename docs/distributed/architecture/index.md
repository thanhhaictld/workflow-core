# Architecture: golden Hub-native execution

The golden runtime separates **worker connectivity**, **matching ownership** and **durable authority**. The transport is distributed dual-stream gRPC with direct continuation, not owner-directed SSE.

[![Golden distributed gRPC topology](../../assets/architecture/golden-topology.png)](../../assets/architecture/golden-topology.png)

*Click to open the full-resolution PNG.*

## Who owns what?

| Component | Authority and boundary |
| --- | --- |
| Worker ingress | L4 TLS passthrough; no business logic |
| Connectivity backend on each Hub | Shared processor session, credits, opaque topology and assignment delivery |
| Matching owner | Per-partition candidate discovery, eligibility and bounded fenced admission |
| PostgreSQL primary | Sole task/owner lease, revision, result, history, inbox and outbox authority |
| Processor | Versioned workflow and activity code; independent slot budgets; downstream idempotency |
| Embedded scheduler | Persisted timers, readiness and wake-up, not matching |

A worker connects to one public endpoint. The Hub routes local matching directly and remote matching over shared private mTLS gRPC channels. An assignment is delivered only after a transaction commits its lease.

## End-to-end fast-path waterfall

[![Fast-path waterfall: matching, activity completion, direct continuation and fallback](../../assets/architecture/fast-path-waterfall.png)](../../assets/architecture/fast-path-waterfall.png)

See [matching and leases](matching-and-leases.md) and [direct continuation](fast-path.md) for the exact semantics. The diagram is a conceptual sequence; eligibility may lead to the ordinary wake/claim path instead.

## Processor affinity (master / SSE)

The separately implemented master runtime supports required and preferred processor placement, durable fallback and authenticated labels. See [Processor affinity](processor-affinity.md) for the master/SSE contracts and qualification. This feature is not yet part of the golden gRPC/direct-continuation path shown above.

## Durable timers and events

```mermaid
sequenceDiagram
    participant W as Processor
    participant G as Connectivity Hub
    participant P as PostgreSQL
    participant S as Scheduler / event ingress
    participant O as Matching owner
    W->>G: Commit waiting snapshot
    G->>P: Persist subscription or timer, complete lease
    Note over W,P: Waiting workflow holds no execution slot
    S->>P: Durable event delivery or due timer wake
    P-->>O: Readiness hint / reconcile
    O->>P: Fenced claim
    P-->>O: Committed lease
    O-->>G: Assignment
    G-->>W: Control stream resumes turn
```

An event or timer persists readiness; neither is a reserved direct continuation from a completed activity. Matching resumes when a compatible worker has capacity.

## Main invariants

PostgreSQL is authoritative; the in-memory candidate cache and notifications are advisory. Partition ownership and task leases have separate fencing epochs. An uncertain response never justifies a second unproven lease. Exact replay of durable mutations uses existing receipt/fencing rules; external business effects still need idempotency.

[Latest verified runtime CI](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/workflow-core/actions/runs/47667045451).

[Connectivity and security](connectivity.md) · [Failover](../operations/failover.md) · [Engineering archive](../reference/engineering-archive.md)
