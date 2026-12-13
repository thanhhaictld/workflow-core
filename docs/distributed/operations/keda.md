# Scaling with KEDA (planned)

!!! note "Planned integration"
    This is a design direction, not a shipped or validated KEDA deployment. No ScaledObject or production scaling guarantee is supplied here.

Scale processor replicas using measured demand and capacity, not just accepted workflow starts. Workflow and activity slots are independent; ready backlog and its age, completion rate and database headroom are useful inputs. The exact metric query and thresholds must be validated against the deployed version.

A proposed integration should:

- Establish a baseline with [four and sixteen processors](../tutorials/day-2-multi-hub.md).
- Select a verified Prometheus metric and distinguish ready, leased and delayed work.
- Bound minimum and maximum replicas, use stabilization and validate slow scale-in with active leases.
- Protect PostgreSQL and downstream services from overload; avoid treating processor scaling as Hub or database HA.
- Test burst, idle, unavailable metrics, recovery and graceful shutdown.

See [observability](observability.md), [throughput tuning](performance-tuning.md) and [failover](failover.md). Publish executable manifests only after these checks pass.
