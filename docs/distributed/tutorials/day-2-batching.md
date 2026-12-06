# Day 2 — Batching, fast path and latency

The golden profile uses bounded cross-worker candidate batching, concurrent admission, demand-aware claim gating and direct continuation. These are distinct mechanisms.

| Mechanism | Golden value | Effect |
| --- | --- | --- |
| Candidate batch cap | 32 | Maximum compatible claims grouped; not a fixed waiting period |
| Admission concurrency | 2 per Hub | Bounded groups running concurrently |
| SQL claim gate | 3 per Hub | Protects shared database pool |
| Direct continuation | true | Eligible completion can grant the next workflow lease atomically |
| Native commit A–D | true in recovery overlay | SQL work and commit-receipt optimization |
| Unconstrained SQL batch claims | false | Independent alternative, not candidate batching |

## 1. Establish the golden baseline

```bash
make ups-4
make obs-test-light OBS_PROCESSOR_COUNT=4
make obs-test OBS_PROCESSOR_COUNT=4
make obs-down OBS_PROCESSOR_COUNT=4
```

Record unique cohorts and all durability assertions. Use [benchmark worksheet](benchmark-worksheet.md).

## 2. Isolate direct continuation

Keep distributed gRPC, processor count, candidate tuning and workload unchanged.

```bash
make ups-4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
make obs-test-light OBS_PROCESSOR_COUNT=4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
make obs-test OBS_PROCESSOR_COUNT=4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
make obs-down OBS_PROCESSOR_COUNT=4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
```

Then repeat with the flag enabled (default). Compare direct-grant rate, workflow and activity ACK latency, throughput, SQL CPU/WAL and pool waits. Some activities are not eligible for a direct continuation; fallback is expected.

## 3. Isolate candidate batching

Example comparison arm (keep the direct fast path on):

```bash
make ups-4 WFC_HUB_CANDIDATE_BATCH_SIZE=1
make obs-test OBS_PROCESSOR_COUNT=4 WFC_HUB_CANDIDATE_BATCH_SIZE=1
make obs-down OBS_PROCESSOR_COUNT=4 WFC_HUB_CANDIDATE_BATCH_SIZE=1
```

Compare against default 32. Change one parameter at a time. Repeat baseline/variant/variant/baseline after warmup. Keep resource limits and VUs fixed. A lower cap may improve latency or hurt throughput; measure rather than assume.

## 4. Separate transport and persistence experiments

Owner-directed SSE and owner-directed dual gRPC are explicit A/B controls. Follow [performance tuning](../operations/performance-tuning.md) for the exact flag combinations. They are not the recommended remote-network deployment.

Candidate claim batching groups admission transactions. Direct continuation fuses completion and next lease. The independent [native activity completion-batch microbenchmark](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/native-task-completion-batch-commit-experiment.md) groups already-completed tasks; it is not the live golden completion route. Its historical throughput results are not current golden measurements.

The [A–D native commit optimizations](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/docs/native-commit-phased-optimization.md) are inherited as enabled defaults from the owner-recovery overlay. For a mixed-version deployment, ensure all Hubs read v1/v2 compact receipts before enabling new receipt writes.

## 5. Decide with evidence

Accept changes only after all durable audits pass. Compare p95/p99, not just throughput. Neither transport changes nor larger batch caps make external effects exactly once.
