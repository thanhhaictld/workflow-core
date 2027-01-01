# Golden state — distributed workflow connectivity

**Selected baseline:** `9df61660da1d6309a876ba2f59c06ca40e1ab476` on
`experiment/distributed-connectivity`. Verified
[CI run 47653601267](https://github.com/thanhhaictld/workflow-core/actions/runs/47653601267)
passed all nine jobs on 6 December 2026. This is the user-selected
development/benchmark golden state, not a production security certification
or a measured throughput ranking.

## Quick start

Prerequisites: Docker Compose v2, GNU Make, PowerShell 7, Python 3 and OpenSSL.
Run from the repository root. Create the local env file once and edit its
development secrets.

```sh
make obs-setup
make ups-4
make obs-test-light OBS_PROCESSOR_COUNT=4
make obs-test OBS_PROCESSOR_COUNT=4
make obs-ps OBS_PROCESSOR_COUNT=4
make obs-logs OBS_PROCESSOR_COUNT=4
make obs-down OBS_PROCESSOR_COUNT=4
# Larger stack: make ups-16
# Destructive cleanup only when intended: make obs-clean OBS_PROCESSOR_COUNT=4
```

The full benchmark is 16,000 workflows, 200 virtual users, 1,800-second timeout.
The light test is 100 workflows and 10 VUs. `OBS_PROCESSOR_COUNT` changes the
resolved Compose model for observation/benchmark commands; it does not rescale
a running deployment. `ups-4` and `ups-16` set the actual replica count.
Direct PowerShell equivalent:
`pwsh -NoProfile -File scripts/owner-recovery.ps1 up -Processors 4`.

## Canonical configuration

Source of truth: [golden.mk](../../deploy/observability/golden.mk). Both Make and the
PowerShell owner-recovery launcher load the literal defaults. Explicit
environment or Make command-line overrides are supported. The .env example
contains local deployment settings, not a separate authoritative tuning profile.
Raw base Compose and the legacy developer bootstrap are explicit compatibility
labs; they do not auto-generate connectivity certificates or overlay.
No database migrations or workflow semantics are changed by this promotion.

| Setting | Golden value |
| --- | --- |
| Hub replicas / matching partitions | 2 / 4 |
| Processor replicas | 4 or 16 |
| Workflow / activity slots per processor | 8 / 8 |
| PostgreSQL pool per Hub | 12 |
| WFC_HUB_TRANSPORT | grpc |
| WFC_HUB_CONNECTIVITY_MODE | distributed |
| WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION | true |
| WFC_HUB_COMPLETION_FAST_PATH_ENABLED | true |
| Claim admission mode / limit / waiters | demand / 3 / 1 |
| Candidate admission concurrency / batch cap | 2 / 32 |
| Candidate matching, cross-worker batching, concurrent admission, backpressure | true |
| Unconstrained SQL batch claims / exact task-ID hints | false / false |
| Snapshot contract reuse, batched history, adaptive claims | true |
| Native event lane / scheduler | subscriptions / true |
| Outbox dispatcher / DB session option | true / -c wfc.hub_notification_outbox=on |
| Outbox batch / min / max delay | 128 / 10ms / 1000ms |
| SQL metrics sampler / legacy task SSE / capacity fanout | false / false / false |
| Observability | Grafana, Prometheus, Tempo, Loki, OTLP, PostgreSQL exporter, monitor |

The owner-recovery overlay also enables all four native commit A–D flags by default. The processor registers policy-benchmark definitions only; the normal benchmark is the routed policy workload.

## Runtime topology

```mermaid
flowchart LR
    P[Remote processors] <-->|"Two duplex streams + restricted HTTPS, mTLS"| LB[L4 worker LB]
    LB --> A[Hub A connectivity + matching]
    LB --> B[Hub B connectivity + matching]
    A <-->|"Shared peer gRPC, mTLS"| B
    A --> DB[(PostgreSQL)]
    B --> DB
    API[Private management API / k6 / monitor] --> A
    API --> B
```

One worker-facing endpoint; one reusable logical channel with control and
execution RPCs per connected processor. Gateway routes local admissions
in-process or forwards batched unary calls to actual owners over shared
peer channels. The owner/epoch and opaque logical-session recovery identity
remain part of grant fencing. PostgreSQL is the durable authority.
Activity completion may atomically lease the next native workflow task and
return it as a direct continuation; otherwise normal matching resumes.
Lease heartbeats, registration, failures and retirement still use restricted
HTTPS REST at the same public endpoint.

| Listener | Lab address / purpose |
| --- | --- |
| Worker L4 ingress | https://localhost:5443 (inside worker network: https://worker-lb:443) |
| Worker TLS on Hub | 5102, mTLS and worker token |
| Peer matching TLS | 5103, separate mTLS CA and peer token |
| Private REST | 5100, management bearer; nginx LB on localhost:5110 |
| Owner-directed gRPC control | 5101, private h2c |
| Grafana / monitor / Prometheus | localhost:3001 / 3002 / 9090 |

Local lab certs are generated under artifacts/connectivity-certs, never
committed. HAProxy lab is one container; use HA ingress, managed secrets,
per-worker identities and authorization before exposing a production service.

## Verified evidence

CI 47653601267: compilation; isolated 4 and 16 processor runtime;
Hub crash and graceful stop; processor crash and graceful stop; Gateway
crash and graceful stop after remote admission. Both runtime sizes validate
network isolation, successful streamed operations, actual direct continuations
and local/remote dispatch. Lifecycle evidence requires survivor completion
before restart, newer task epoch, no duplicate durable result/completion
events, and stale heartbeat rejection (stale commit rejection for direct
continuation tests).

Earlier CI 47648013119 measured one recovery per fault scenario:
Hub crash 60.66s, Hub graceful 67.76s, worker crash 59.86s, worker graceful
60.63s, gateway crash 51.48s, gateway graceful 53.35s. These are task recovery
times including lease expiry, not connection reconnect latency or an SLO.
The historical measurements used zero-grace Docker stop for crash injection.
CI 47665191375 exposed a SIGTERM/forced-kill race, so the lifecycle tests
now use direct SIGKILL for abrupt crashes; the corrected harness passed all nine jobs in [CI 47667045451](https://github.com/thanhhaictld/workflow-core/actions/runs/47667045451). The latest golden runtime CI [47668157066](https://github.com/thanhhaictld/workflow-core/actions/runs/47668157066) also passed all nine jobs. Graceful workers cancel cooperatively; bounded drain
and explicit safe task handoff are future work. At-least-once external business effects require
downstream idempotency. Sustained 16k throughput, database HA, production
authorization and certificate rotation remain separate validation work.

## Explicit A/B controls

Stop the current stack using its original flags before switching modes.
Preserve the same workload, slot counts and resource limits across runs.
```sh
# Owner-directed SSE with direct continuation (transport-only control)
make ups-4 WFC_HUB_TRANSPORT=sse WFC_HUB_CONNECTIVITY_MODE=owner
# Owner-directed dual gRPC
make ups-4 WFC_HUB_TRANSPORT=grpc WFC_HUB_CONNECTIVITY_MODE=owner
# Disable direct continuation independently
make ups-4 WFC_HUB_EXPERIMENTAL_DIRECT_CONTINUATION=false
```
Pass the same explicit overrides to subsequent obs-* commands for that run.
Historical SSE tests and raw Compose controls remain available. They must not
be mistaken for the selected golden state. See
[distributed connectivity implementation](distributed-connectivity-experiment.md)
and [current runtime](current-runtime.md).
