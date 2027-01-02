# Day 2 — Scale two Hubs and remote processors

Continue from [Day 1](day-1-first-workflow.md) on the golden gRPC development profile.

[![Golden distributed gRPC topology](../../assets/architecture/golden-topology.svg)](../../assets/architecture/golden-topology.svg)

## 1. Compare the two supported sizes

| Setting | Four processors | Sixteen processors |
| --- | --- | --- |
| Hub replicas / matching partitions | 2 / 4 | 2 / 4 |
| Workflow + activity slots per processor | 8 + 8 | 8 + 8 |
| Total configured slots | 64 | 256 |
| PostgreSQL pool per Hub | 12 | 12 |
| Transport / direct continuation | distributed gRPC / on | distributed gRPC / on |

The slot counts are configured budgets, not a throughput guarantee. Direct continuation can reserve part of the workflow budget.

```bash
make ups-4
make obs-test-light OBS_PROCESSOR_COUNT=4
make obs-test-4k OBS_PROCESSOR_COUNT=4
make obs-test OBS_PROCESSOR_COUNT=4
make obs-down OBS_PROCESSOR_COUNT=4

make ups-16
make obs-test-light OBS_PROCESSOR_COUNT=16
make obs-test-4k OBS_PROCESSOR_COUNT=16
make obs-test OBS_PROCESSOR_COUNT=16
```

Use the same hardware, workflow, load and flags. `OBS_PROCESSOR_COUNT` controls the resolved inspection/benchmark model; it does not rescale a live stack. The up targets set actual replicas. Benchmark commands use the routed policy workload (default unordered), not the native-only offboarding k6 scenario.

## 2. Verify isolated connectivity

Both Hubs own partitions according to durable matching-owner leases. A worker connects to `https://worker-lb:443`, not individual Hub URLs. The gateway dispatches local matching in-process or remote matching using shared peer gRPC. The worker learns opaque session/partition/epoch identities, not private network endpoints.

For a named disposable four-processor lab, the read-only CI probe can check the actual network and certificate boundary:

```bash
make obs-down OBS_PROCESSOR_COUNT=16
make ups-4 OWNER_PROJECT=wfc-golden-demo
python deploy/observability/benchmark/connectivity_probe.py --project wfc-golden-demo --processors 4 --output artifacts/golden-demo/network.json
make obs-test-light OWNER_PROJECT=wfc-golden-demo OBS_PROCESSOR_COUNT=4
```

The probe assumes the default lab ports and generated certificates. Use the same project name for subsequent obs commands. It tests private DNS/TCP isolation, valid mTLS, untrusted CA rejection, invalid token and blocked management/peer routes.

## 3. Inspect the system

- Grafana: `http://localhost:3001`; monitor: `http://localhost:3002`; Prometheus: `http://localhost:9090`.
- Expect one control and one execution stream per connected processor in the healthy golden lab.
- Observe local/remote admission, direct continuation outcomes, REST fallbacks, database pool waits, backlog and tail latency.

Two Hubs help availability and matching scale-out. They share one writable PostgreSQL primary; neither can independently grant durable work without it.

## 4. Validate recovery

Use the [dedicated lifecycle tests](../operations/failover.md), not an arbitrary kill during a shared benchmark. They prove survivor-only completion while the victim stays down, and recovery with newer lease epochs.

[Latest verified runtime CI](https://github.com/thanhhaictld/outpost-oss/actions/runs/47668157066) (9/9 jobs passed), including the [corrected direct-SIGKILL suite](https://github.com/thanhhaictld/outpost-oss/actions/runs/47667045451).

Next: [batching and latency](day-2-batching.md), [PostgreSQL topology](day-2-postgresql.md).
