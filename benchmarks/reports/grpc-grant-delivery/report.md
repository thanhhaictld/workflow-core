# gRPC grant delivery benchmark

Delivering completed grants individually increased durable throughput from
42.3 to 117.9 workflows/s in this comparison, a 179% increase. The change
removes batch-level waiting in both local and remote owner dispatch while
retaining candidate admission batching.

| Metric | Before fix | After fix |
| --- | ---: | ---: |
| Durable workflows/s | 42.3 | 117.9 |
| Workflow p95 / p99 | 86.9 / 88.3 s | 27.2 / 27.9 s |
| First native claim p95 / p99 | 32.8 / 35.5 s | 7.3 / 8.3 s |
| PostgreSQL CPU per completion | 48.0 ms | 43.3 ms |
| Completed / failed workflows | 4,000 / 0 | 4,000 / 0 |
| Extra task attempts / duplicate activity results | 0 / 0 | 0 / 0 |

Each cohort submitted 4,000 unordered policy workflows with 100 k6 virtual
users. The configuration used two Hubs, four matching partitions, 16
processors with eight activity and eight workflow slots each, two candidate
admission groups per Hub, a three-slot PostgreSQL claim gate and a
12-connection pool per Hub. Distributed gRPC and direct continuation were
enabled; monitor Hub queries and the Hub database sampler were disabled.
Each measured run followed a 1,000-workflow warmup.

The control used an image built from commit
`a2bf38041502c281922223449fdd2075bf957640`; the patched image used the
grant-delivery changes in this worktree. Throughput is the completed count
divided by the time from the first persisted workflow to the last completion.
First-claim latency measures initialization ready-to-claim. PostgreSQL CPU
includes the workload setup and summary polling, but excludes the bulk audit
export.

The cohorts ran sequentially against a growing database: the control began
after 1,000 workflow inserts and the patched run after 16,010. Other local
stacks remained active. These differences limit the comparison; it is not a
restored-snapshot A/B test. Two earlier patched cohorts measured 113.2 and
114.4 workflows/s and had the same durable audit counts.

The local raw manifests, audits and stage measurements are available in
[`artifacts/perf/grpc-grant-delivery`](../../../artifacts/perf/grpc-grant-delivery/report.md).
That generated directory is ignored by Git and is available only where the
run artifacts have been retained.
