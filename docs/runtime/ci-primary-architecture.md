# CI contract: primary Hub runtime

The selected golden state is distributed gRPC connectivity, bounded
partition-owned candidate matching, PostgreSQL-fenced admission and direct
continuation. See [golden state](golden-state.md).
SSE remains a regression control for owner-directed delivery.

## Pull request checks

Each workflow selects changes by path. New revisions cancel older runs of the
same check on that PR. Manual runs remain independent.

| Workflow | Coverage |
| --- | --- |
| `distributed-connectivity-experiment.yml` | Golden gRPC profile with 4 and 16 processors, mTLS, network isolation, local and remote admission, direct continuation and six lifecycle faults |
| `distributed-runtime.yml` | PostgreSQL integration, native crash recovery, local bootstrap, Windows script validation and the Vite monitor build. Changes select affected jobs. Manual dispatch runs all four. |
| `go-remote-worker-experiment.yml` | Generated bindings, Go race tests, mixed-language execution and worker failover |
| `workflow-hub-candidate-sse-failover.yml` | Hub and worker crashes, fencing, credit cleanup and recovery |
| `workflow-hub-processor-affinity-failover.yml` | Required and preferred placement, crash and graceful shutdown |
| `workflow-hub-sse-push-e2e.yml` | Owner-directed push on two Hubs and four matching partitions, routed workflows and post-crash worker reuse |
| `workflow-hub-observability.yml` | Prometheus metrics, Grafana, live monitor API and SSE worker registration |
| `dotnet.yml` | Eight core and provider suites on affected PRs, merge queue checks and all pushes to master |
| `docs-pages.yml` | Build and validate documentation on affected PRs. Deploy only on master pushes affecting documentation or manual runs on master. |
| `workflow-lint.yml` | Validate workflow and composite action changes |

The manual `release.yml` workflow publishes Hub and Monitor images and the .NET Hub client to NuGet. The Go SDK uses a separate module tag.

## Manual benchmark runs

For performance-sensitive changes, run the relevant scenario after correctness
checks pass. Select the PR branch in Actions and verify the run's commit matches
the revision under review. Attach the run link and comparison artifacts to the PR.
Compare identical runner configurations. Shared-runner throughput varies.

| Workflow | Values for `scenario` | Optional inputs |
| --- | --- | --- |
| `benchmark-native-commit.yml` | `phase-A`, `phase-B`, `phase-C`, `phase-D`, `task-commit`, `golden-prep`, `abcd-1000` | Each phase runs its own correctness checks and OFF/ON/ON/OFF comparison. |
| `benchmark-continuation.yml` | `direct-ab`, `make-smoke`, `observability-smoke`, `direct-runtime`, `dual-stream`, `sse-failover`, `grpc-failover` | `direct-ab` accepts `count` from 32 to 16000, default 1000. Historical transport controls use owner mode. |
| `benchmark-hub.yml` | `load-1000`, `affinity`, `sse-stress` | `affinity` accepts `processors` of 4 or 16 and `workflows` of 1000 or 16000. Defaults are 4 and 1000. |

To reproduce the two-mode Hub load check or the 16-processor SSE stress run,
replace `my-branch` with the branch under review.

```sh
gh workflow run benchmark-hub.yml --ref my-branch -f scenario=load-1000
gh workflow run benchmark-hub.yml --ref my-branch -f scenario=sse-stress
```

## Superseded CI

Deleted CI workflows for polling/event-gated matching, old adaptive SQL
admission A/B switches, artificial indexed bucket variants, direct database
scheduler baselines, historical two-Hub ownership experiments and older
processor-scaling permutations. Their benchmark scripts, SQL and investigation
documents remain in the repository as historical artifacts. We removed the
**automatic workflow invocations**, not the underlying domain tests.

A change to the supported runtime must preserve candidate matching and
owner-fenced SSE. The retained task-SSE distributor and capacity-fanout worker
modes are independently controlled by `WFC_HUB_TASK_SSE_PUSH` and
`WFC_HUB_WORKER_CAPACITY_FANOUT`; task SSE wins if both are enabled. CI checks `candidateEnabled`,
actual connected SSE sessions, durable completions and fencing rather than
searching for legacy startup log messages.
