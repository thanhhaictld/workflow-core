# Benchmark worksheet — golden fast path and gRPC

Record every trial against the same workflow definition, run size, offered load, hardware, database and warmup. The golden stack uses the routed policy workload; do not compare it directly with the older native-only offboarding or persistence microbenchmarks.

| Trial | Command flags relative to golden |
| --- | --- |
| A: golden | None |
| B: no direct continuation | `WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false` |
| C: owner-directed dual gRPC | `WFC_HUB_CONNECTIVITY_MODE=owner` |
| D: owner-directed SSE | `WFC_HUB_CONNECTIVITY_MODE=owner WFC_HUB_TRANSPORT=sse` |
| E: larger processor count | `make ups-16`, same flags |

Use [performance tuning](../operations/performance-tuning.md) for startup/cleanup commands. Owner-directed controls change the network topology and security boundary; record that difference.

| Setting / result | Baseline | Variant |
| --- | --- | --- |
| Commit SHA, golden.mk hash and effective settings | | |
| Processor count, slots, Hub count, partitions | | |
| TLS/transport/connectivity/direct continuation | | |
| Workload, iterations, VUs and duration | | |
| Accepted / completed / failed workflows | | |
| Durable workflows/s and workflow p50/p95/p99 | | |
| Ready-to-lease p95/p99 and backlog | | |
| Activity completion ACK p95/p99 | | |
| Local/remote admission mix and batch fill | | |
| Direct offers/grants/fallback and REST fallback | | |
| gRPC streams and reconnects | | |
| PostgreSQL CPU-ms/workflow, WAL bytes/workflow | | |
| Pool waits, locks, lease expiries and stale rejects | | |
| Durable audit and fault/recovery evidence | | |

Run A/B/B/A with repetitions, keep raw artifacts, and report variation across trials. One 100-workflow smoke test is a correctness gate, not a capacity measurement. No comparative 16k throughput claim is part of the selected functional baseline.
