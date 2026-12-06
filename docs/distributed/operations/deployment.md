# Deploy and observe the golden lab

!!! important "Run the golden branch"
    The Pages site is published from `master`; the validated runtime and launcher live on `experiment/distributed-connectivity`. Check out that branch before running these commands. The documentation publication does not promote runtime code to master.

Prerequisites: Git, Docker Compose v2, GNU Make, PowerShell 7, Python 3 and OpenSSL. All commands run from the repository root.

```bash
git clone https://github.com/thanhhaictld/workflow-core.git
cd workflow-core
git fetch origin
git switch experiment/distributed-connectivity
make obs-setup
# Review local database/admin credentials in scaling/observability/.env.
make ups-4
```


## Lifecycle and sizing

```bash
make obs-config OBS_PROCESSOR_COUNT=4
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-logs OBS_PROCESSOR_COUNT=4
make obs-test-light OBS_PROCESSOR_COUNT=4
make obs-test-4k OBS_PROCESSOR_COUNT=4
make obs-test OBS_PROCESSOR_COUNT=4
make obs-down OBS_PROCESSOR_COUNT=4
# Start same configuration with more processors:
make ups-16
```

The light, 4k and full workloads are 100/10, 4000/100 and 16000/200 workflows/VUs respectively. Full timeout: 1800 seconds. The default workload is `K6_POLICY_MODE=unordered`; `partition` is a separate control. Results default to `artifacts/owner-recovery`. `obs-config` may include secrets: do not upload its raw output.

Direct PowerShell equivalent: `pwsh -NoProfile -File scripts/owner-recovery.ps1 up -Processors 4`. Both launchers load [Canonical profile](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/golden.mk). Raw Compose and scripts/dev.ps1 are compatibility labs, not the full golden topology.

## Service endpoints and observability

| Service | Default lab endpoint |
| --- | --- |
| Private management LB | http://127.0.0.1:5110 |
| Worker ingress | https://localhost:5443 (mTLS required) |
| Grafana | http://localhost:3001 |
| Prometheus | http://localhost:9090 |
| Workflow monitor | http://localhost:3002 |
| Collector scrape | http://localhost:9464 |

| Signal | PromQL / panel |
| --- | --- |
| Active control/execution RPCs | `sum by (lane) (workflow_hub_grpc_worker_streams)` |
| Local vs remote admission | `sum by (path,operation) (rate(workflow_hub_connectivity_dispatch_total[1m]))` |
| Direct continuation outcomes | `sum by (outcome) (rate(workflow_hub_direct_continuation_outcomes_total[1m]))` |
| Direct grants received | `sum(rate(workflow_hub_grpc_worker_direct_grants_total[1m]))` |
| Streamed operations | `sum by (operation) (rate(workflow_hub_grpc_worker_operations_total[1m]))` |
| REST fallback | `sum by (operation) (rate(workflow_hub_grpc_worker_fallbacks_total[1m]))` |

Also track backlog, lease expiry, SQL CPU/WAL/pool waits, schedule-to-start and workflow p95/p99. The bundled Grafana runtime dashboard and PostgreSQL dashboard include the existing metrics; Tempo and Loki support traces/logs. Compare cohort deltas, not cumulative lifetime totals.

## Certificates and cleanup

Lab certificates are generated beneath `artifacts/connectivity-certs/<project>` (never commit private keys). They are disposable 30-day credentials. To regenerate expired lab credentials, stop that project and remove only its certificate directory before starting again. See [security boundary](../architecture/connectivity.md).

Use `OWNER_PROJECT` consistently if running a named lab and choose nonconflicting ports for concurrent labs. `make obs-down` retains volumes. `make obs-clean` deliberately removes persistent Compose volumes: use only when data loss is intended.

[Lifecycle recovery](failover.md) · [Troubleshooting](../reference/troubleshooting.md)
