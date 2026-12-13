# Observability

The golden Compose lab includes Grafana, Prometheus, Tempo, Loki and the workflow monitor. Follow [deployment](deployment.md) for the actual endpoints and current metric names.

| Question | Signals |
| --- | --- |
| Is work accumulating? | Ready backlog, oldest pending age, completion rate |
| Where is latency spent? | Schedule-to-start, activity execution, durable claim/commit, workflow p95/p99 |
| Is the processor saturated? | Workflow/activity capacity and active slots |
| Is connectivity healthy? | gRPC control/execution streams, reconnect and fallback signals |
| Is the database the bottleneck? | SQL CPU, WAL, pool waits, locks, transaction duration |
| Is recovery safe? | Lease expiry, stale result rejection, recovery outcomes and durable history |

Correlate one workflow ID with task and attempt history. Use traces for timing, metrics for fleet health and logs for detailed errors; avoid payloads and secrets in telemetry. A successful HTTP start is not a completed workflow.

Define alert thresholds from an agreed SLO and load baseline rather than arbitrary defaults. See [performance tuning](performance-tuning.md) and [troubleshooting](../reference/troubleshooting.md).
