# Learn the golden distributed runtime in two days

Follow the golden gRPC development profile throughout. The SSE worker transport is a separate distributed mode and is not a prerequisite for this path.

## Day 1 — Run and understand a real workflow

1. [Start the four-processor golden lab](tutorials/day-1-first-workflow.md). Submit the registered routed-activity policy workflow through the private management API.
2. Inspect the durable workflow snapshot, completion summary, history and Grafana. Understand the difference between an accepted start, a committed task lease and a completed workflow.
3. Read [the execution cycle](architecture/matching-and-leases.md) and [fast-path continuation](architecture/fast-path.md). Follow an activity result through the atomic completion and optional next lease.

Checkpoint: 100/100 workflows complete with the durable audit, and the gRPC/direct continuation metrics show real execution.

## Day 2 — Scale, recover and measure

1. [Two Hubs and remote processors](tutorials/day-2-multi-hub.md): compare four and sixteen replicas with unchanged tuning.
2. [Connectivity and mTLS](architecture/connectivity.md): understand the public worker endpoint and the separate private peer transport.
3. [Lifecycle failover](operations/failover.md): distinguish SIGKILL and SIGTERM; explain why task lease expiry can dominate recovery.
4. [Batching](tutorials/day-2-batching.md) and [benchmark worksheet](tutorials/benchmark-worksheet.md): run matched workloads, including fast path on/off and owner-directed controls.
5. [PostgreSQL topology](tutorials/day-2-postgresql.md): distinguish Hub HA from database HA and independent database sharding.

Checkpoint: explain durable fencing, reproduce the golden benchmark and use evidence to decide whether a change is an improvement.

Next: [deployment](operations/deployment.md), [configuration](reference/configuration.md), [troubleshooting](reference/troubleshooting.md) and the [engineering archive](reference/engineering-archive.md).

## Optional SSE affinity lab

Run the [processor affinity lab](tutorials/processor-affinity.md) to compare required placement with preferred fallback after a processor failure. Its placement claims apply to the tested SSE worker path, not automatically to the gRPC profile above.
