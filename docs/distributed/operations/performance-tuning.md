# Throughput tuning on the golden path

Start with the [golden lab](deployment.md) and [benchmark worksheet](../tutorials/benchmark-worksheet.md). Keep durable correctness as the first gate.

## Experiment matrix

| Arm | Startup command |
| --- | --- |
| Golden | `make ups-4` |
| Direct continuation off | `make ups-4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false` |
| Owner-directed gRPC | `make ups-4 WFC_HUB_CONNECTIVITY_MODE=owner` |
| Owner-directed SSE | `make ups-4 WFC_HUB_TRANSPORT=sse WFC_HUB_CONNECTIVITY_MODE=owner` |
| Scale processors | `make ups-16` |

Use the same explicit overrides and `OBS_PROCESSOR_COUNT` on all associated obs commands. Stop the current topology before changing it. Owner-directed controls require private owner reachability and have a different TLS/network boundary. For transport attribution, keep direct continuation enabled on both arms. For fast-path attribution, keep distributed connectivity unchanged.

## Tune distinct bottlenecks

| Layer | Controls | Evidence |
| --- | --- | --- |
| Processor | Replicas; workflow/activity slots | Saturation, pending/active credits, downstream limits |
| Connectivity | Local vs remote routing; shared peer channels | Admission latency, remote mix, streamed/fallback operations |
| Matching | Batch cap 32, concurrency 2, cross-worker batching, backpressure | Batch fill, fairness, schedule-to-start |
| SQL admission | Demand gate 3, pool 12 | Pool wait, lock/claim duration, CPU |
| Direct continuation | On/off, reserved workflow slot | Direct grants, fallback, ACK latency |
| Native commit | A–D overlay defaults, snapshot reuse, receipt compatibility | CPU/WAL per completed workflow, commit p95/p99 |

The golden baseline is functionally validated, not a measured maximum capacity. No additional database or gRPC broker is introduced. Remote batches serialize per logical owner session; investigate queueing before increasing concurrency. A direct lease avoids a matching/claim/delivery cycle but still requires an atomic database commit.

Run matched 100-workflow correctness tests, then 4k and 16k cohorts. Repeat in A/B/B/A order on controlled hardware. Compare durable workflows/s, p95/p99, database cost, fallback, recovery and backlog. Reject a variant if fencing or audit fails. Historical microbenchmarks are preserved in the [engineering archive](../reference/engineering-archive.md), not presented as current golden throughput.
