# Configuration reference — golden profile

The effective golden launch configuration is [Canonical profile](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/golden.mk) plus the [owner-recovery overlay](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/compose.owner-recovery.yaml) and [connectivity overlay](https://github.com/thanhhaictld/workflow-core/blob/experiment/distributed-connectivity/scaling/observability/compose.connectivity.yaml). Make and PowerShell load the same profile; explicit environment or Make arguments can override it. These are development launch defaults, not generic library defaults.

## Complete shared profile

| Setting | Value |
| --- | --- |
| `WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION` | `true` |
| `WFC_HUB_TRANSPORT` | `grpc` |
| `WFC_HUB_CONNECTIVITY_MODE` | `distributed` |
| `WFC_HUB_REUSE_SNAPSHOT_CONTRACTS` | `true` |
| `WFC_HUB_METRICS_SAMPLER_ENABLED` | `false` |
| `WFC_HUB_DB_POOL` | `12` |
| `WFC_HUB_CLAIM_ADMISSION_ENABLED` | `true` |
| `WFC_HUB_CLAIM_ADMISSION_MODE` | `demand` |
| `WFC_HUB_CLAIM_ADMISSION_LIMIT` | `3` |
| `WFC_HUB_CLAIM_ADMISSION_MAX_WAITERS` | `1` |
| `WFC_HUB_BATCH_UNCONSTRAINED_CLAIMS` | `false` |
| `WFC_HUB_SPLIT_BATCH_CLAIM_CANDIDATES` | `true` |
| `WFC_HUB_MATCHING_INDEXED_BUCKET_CLAIMS` | `true` |
| `WFC_HUB_COMPLETION_FAST_PATH_ENABLED` | `true` |
| `WFC_HUB_BATCH_HISTORY_ENABLED` | `true` |
| `WFC_HUB_NATIVE_EVENT_LANE_MODE` | `subscriptions` |
| `HUB_SCHEDULER_ENABLED` | `true` |
| `WFC_HUB_ADAPTIVE_CLAIMS` | `true` |
| `WFC_HUB_MATCHING_PARTITIONS` | `4` |
| `WFC_HUB_TASK_SSE_PUSH` | `false` |
| `WORKFLOW_WORKERS` | `8` |
| `ACTIVITY_WORKERS` | `8` |
| `WFC_HUB_WORKER_MAX_SHARD_POLLS` | `4` |
| `WFC_HUB_WORKER_MAX_INFLIGHT_PER_LANE` | `0` |
| `WFC_HUB_WORKER_CAPACITY_FANOUT` | `false` |
| `WFC_HUB_PUSH_ENABLED` | `true` |
| `WFC_HUB_PUSH_TRUSTED_OWNERS` | `http://hub:5100,http://hub-2:5100` |
| `WFC_HUB_MATCHING_CANDIDATES_ENABLED` | `true` |
| `WFC_HUB_CANDIDATE_TASK_ID_HINTS_ENABLED` | `false` |
| `WFC_HUB_CANDIDATE_ADMISSION_CONCURRENCY` | `2` |
| `WFC_HUB_CANDIDATE_BACKPRESSURE` | `true` |
| `WFC_HUB_CANDIDATE_CROSS_WORKER_BATCH` | `true` |
| `WFC_HUB_CANDIDATE_CONCURRENT_ADMISSION` | `true` |
| `WFC_HUB_CANDIDATE_BATCH_SIZE` | `32` |
| `WFC_HUB_PG_OPTIONS` | `-c wfc.hub_notification_outbox=on` |
| `WFC_HUB_OUTBOX_ENABLED` | `true` |
| `WFC_HUB_OUTBOX_BATCH_SIZE` | `128` |
| `WFC_HUB_OUTBOX_MIN_DELAY_MS` | `10` |
| `WFC_HUB_OUTBOX_MAX_DELAY_MS` | `1000` |

The trusted-owner list in golden.mk is retained for owner-directed controls. The distributed connectivity overlay explicitly clears it on isolated workers.

## Effective overlay defaults

| Setting | Golden value / meaning |
| --- | --- |
| `POLICY_BENCHMARK_ENABLED` / `POLICY_BENCHMARK_ONLY` | true / true; register routed policy definitions |
| `WFC_HUB_NATIVE_SKIP_EMPTY_SUBS_SQL` | true |
| `WFC_HUB_NATIVE_BULK_EVENT_SQL` | true |
| `WFC_HUB_NATIVE_BULK_ACTIVITIES` | true |
| `WFC_HUB_NATIVE_COMPACT_RECEIPT` | true (all peers must support v1/v2 reads) |
| `WFC_HUB_PG_NOTIFY_ENABLED` | true by default |
| `WFC_HUB_URL` (worker) | https://worker-lb:443 |
| `WFC_HUB_PUSH_TRUSTED_OWNERS` (worker) | empty |
| `WFC_HUB_ALLOW_INSECURE_HTTP` (worker) | false |
| `WFC_HUB_AUTH_TOKEN` | separate management vs worker bearer in lab |
| `WFC_HUB_WORKER_CA`, `WFC_HUB_WORKER_CERT`, `WFC_HUB_WORKER_CERT_PASSWORD` | client trust and identity |
| `WFC_HUB_PUBLIC_CERT`, `WFC_HUB_PUBLIC_CERT_PASSWORD`, `WFC_HUB_PUBLIC_CLIENT_CA` | public listener server identity and client trust |
| `WFC_HUB_PEER_CERT`, `WFC_HUB_PEER_CERT_PASSWORD`, `WFC_HUB_PEER_CA` | separate peer identity and trust |
| `WFC_HUB_WORKER_TOKEN`, `WFC_HUB_PEER_TOKEN` | distinct lab credentials |
| `WFC_PG` | Hub only; never processor |

## Processor affinity (master / SSE only)

These settings belong to the master implementation, not the golden launch profile above. Apply migrations 041–043 and upgrade all admitting Hubs before enabling submissions. See the [processor affinity guide](../architecture/processor-affinity.md) for credential configuration, API examples and mixed-version limits.

| Setting | Scope / default |
| --- | --- |
| `WFC_HUB_PROCESSOR_AFFINITY_ENABLED` | Hub; off by default |
| `WFC_HUB_EXTENDED_AFFINITY_ENABLED` | Hub; off by default; requires first flag |
| `WFC_HUB_PROCESSOR_TOPOLOGY_CREDENTIALS` | Hub; JSON digest-to-topology map |
| `WFC_PROCESSOR_REGION` | Processor; optional region |
| `WFC_PROCESSOR_NODE_ID` | Processor; region-scoped node |
| `WFC_PROCESSOR_ZONE` | Processor; optional descriptive zone |
| `WFC_PROCESSOR_LABELS` | Processor; JSON object, max eight pairs |
| `WFC_PROCESSOR_TOPOLOGY_KEY` | Processor; secret, inject securely |

## Launcher and benchmark

| Setting / command | Value |
| --- | --- |
| `make ups-4` / `make ups-16` | Actual processor replica count |
| `OBS_PROCESSOR_COUNT` | Resolved obs command model, default 16; use 4 for smaller lab |
| `OBS_ENV_FILE` | scaling/observability/.env |
| `OWNER_PROJECT` | Worktree-derived project unless explicitly set |
| `OWNER_RESULTS` | artifacts/owner-recovery |
| `OWNER_PYTHON` | python; choose python3 if needed |
| `K6_POLICY_MODE` | unordered; partition is alternative |
| `obs-test-light` | 100 workflows / 10 VUs |
| `obs-test-4k` | 4000 / 100 |
| `obs-test` | 16000 / 200 / 1800s |
| `WFC_WORKER_PUBLIC_PORT` | 5443 by default |

Review effective configuration with `make obs-config OBS_PROCESSOR_COUNT=4`. Its output includes lab credentials; redact before sharing. Keep CI-only fault variables unset during normal operation. The experimental direct-continuation flag is enabled by default; the separate completion fast-path flag is also enabled.

[Connectivity](../architecture/connectivity.md) · [Performance controls](../operations/performance-tuning.md)
