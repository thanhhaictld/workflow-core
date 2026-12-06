# Troubleshooting the golden runtime

Start with `make obs-ps OBS_PROCESSOR_COUNT=4` and `make obs-logs OBS_PROCESSOR_COUNT=4` (use 16 or the actual project as appropriate). Inspect effective config with `make obs-config`; do not share raw secrets.

| Symptom | What to check |
| --- | --- |
| Missing worker-lb or private-network isolation | Run the golden launcher, not raw Compose; verify distributed profile and connectivity overlay |
| Startup fails generating certificates | OpenSSL and Python installed; certificate mount directories accessible; OWNER_PYTHON correct |
| TLS handshake fails | Expired lab cert, CA chain, hostname, PFX password and client cert; never disable validation |
| Worker gets 401/403 | Worker bearer distinct from admin/peer credentials; correct listener and allowlisted method |
| Management API blocked | Use private REST LB :5110; public worker listener intentionally rejects management routes |
| Only one active gRPC lane | Both RPCs attach to the same live gateway; inspect TLS, session reconnect and proxy routing |
| No assignments despite both streams | Registered versions, matching partitions, live logical owner topology, available slot credits and PostgreSQL admission |
| Remote admissions stall | Private peer mTLS, trusted peer list, owner epoch, RPC latency and bounded per-session queue |
| Direct continuation never granted | Flag enabled, routed activity workload, free workflow reservation, capability/version, current owner, eligible native wake; inspect fallback outcomes |
| REST fallback increases | Inspect uncertain streamed operations and reconnects; heartbeat/registration/recovery REST is normal |
| No onboarding/offboarding definition | Golden policy-only processor registers policy-benchmark definitions; use policy-unordered v1 |
| Throughput drops with more processors | Compare DB pool/CPU, admission waits, remote dispatch, backlog, ACK and p99 |
| Worker cannot resolve private Hub DNS | Expected in isolated mode; connect only to worker ingress |
| Hub/worker stopped but task not immediately recovered | Matching-owner release differs from task lease expiry; see failover evidence |
| Duplicate external effect | Use stable dispatch identity/downstream idempotency; durable fencing does not provide exactly-once effects |
| CI crash test logs graceful stop | Use direct SIGKILL, not docker stop --time 0; scope witnesses to current process |

## Confirm health

Check the private management readiness endpoint and registered definitions. In Grafana expect one control and execution stream per connected processor, local/remote dispatch and direct grant activity during the policy workload. Run `make obs-test-light OBS_PROCESSOR_COUNT=4` before large benchmarks.

If generated lab certificates expire, stop the named project, remove its generated certificate directory only, and restart. Do not delete the PostgreSQL volume merely to fix certificates.

```bash
make obs-down OBS_PROCESSOR_COUNT=4
# Destructive, only for a disposable lab:
# make obs-clean OBS_PROCESSOR_COUNT=4
```


See [deployment](../operations/deployment.md), [connectivity](../architecture/connectivity.md), [failover](../operations/failover.md) and [configuration](configuration.md).
