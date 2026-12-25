# Go offboarding processor

This side-effect-free sample registers only `offboarding/tenant-offboarding-fast` v1 using `sdk.NewWorkflow[offboardingData](id, version).StartWith(...).Then(...).Build()`. It checks a `tenantId` (also accepts .NET's `TenantId`) and runs validation, access revocation, and resource removal as three sequential local steps. Each successful step is committed in its own workflow decision before the next step runs. It performs no tenant deletion and makes no external calls. `WithSnapshotFormat` and `WithInput` retain the `go-offboarding/v1` snapshot and input behavior, including the step and retry attempt, so existing snapshots can resume. Do not run it beside the .NET processor against the same Hub and definition.

## Isolated Docker lab

Install GNU Make, PowerShell 7, Docker Compose v2, Python 3, and OpenSSL. Build the worker in Docker; local Go tests require Go 1.23 or newer.

```sh
make obs-setup
# Configure WFC_HUB_AUTH_TOKEN and PG_PASSWORD in scaling/observability/.env.
make go-obs-config
make go-ups-4
make go-obs-ps
make go-obs-test-light
make go-obs-test
make go-obs-logs
make go-obs-down
```

The Go project is worktree-specific and uses its own Compose PostgreSQL volume. Its defaults are `GO_PORT_BASE=15100`: Hub 15100, Hub 2 15101, Hub LB 15110, worker LB 15111, Grafana 15120, monitor 15121, Prometheus 15130, Tempo 15140, OTLP HTTP 15150 and owner metrics 15189. Pass the same `GO_OWNER_PROJECT` and `GO_OWNER_PORT_BASE` overrides to every command. `go-obs-down` preserves data; never use `obs-clean` for this lab.

The worker uses eight workflow slots per container, four matching partitions and four replicas, for a maximum of 32 concurrent workflow leases. The Go processor receives only its client CA, certificate and key, mounted read-only. It does not receive PostgreSQL credentials, Hub admin credentials, peer credentials or the CA signing key. The cert launcher verifies expiry, trust and key pairing, including when reusing an existing cert directory. Go mTLS uses `worker-lb` as the TLS server name.

## Tests and limits

Run `go test ./...` from this directory and `go test ./...` from `scaling/sdk/go`. The generic builder tests cover validation, cancellation, failure, replay, immutable built definitions, and avoiding repeated successful steps. The sample tests cover the old snapshot fixture, input compatibility, ordered durable history, and one-minute retry state. The k6 smoke path uses 100 starts / 10 VUs; the full target uses 1,000 starts / 100 VUs. Each run gets a unique run ID and waits for durable complete/failed counts before returning. It verifies a persisted sample snapshot's three flags and tenant ID.

The Hub has no public authenticated list API for worker sessions. Startup checks four running Go containers, a `Go worker attached` log from each live container, and the expected native definition, then runs an end-to-end canary for durable readiness. Registration metadata alone can persist after workers stop, so it cannot satisfy readiness by itself. Go-specific process and lease telemetry is not yet exported; use Compose logs and existing Hub metrics. The first release does not claim throughput parity, cross-runtime takeover, policy activities or 64-partition matching.

The original isolated-lab measurements above were collected before the builder migration, when the sample completed all local work in one decision. They are retained as historical evidence and do not measure the current per-step commit path. Rerun the listed isolated smoke and load commands to measure this implementation; no throughput parity claim is made.

The offboarding-enabled .NET reference was run in a separate Compose project and database. Success produced `StepCompleted` at step IDs 0, 1, and 2 and ended `Complete`. Missing, explicit null, empty, and whitespace `TenantId` inputs all produced a `WorkflowError` payload whose camel-case `message` is exactly `TenantId is required`, then a `PointerTransition` with status `Failed` and a scheduled retry around 60 seconds later. The durable workflow status stays `Runnable`; four errors per invalid workflow were observed on the isolated fixture, each with `stepId` 0 and the exact same message. The Go sample preserves that behavior: it emits `StepStarted`, `WorkflowError` with the same message and step ID 0, `PointerTransition`, and a one-minute timer on every retry. A live Go missing-ID run persisted `Runnable`, `go-offboarding/v1`, one-minute retry timers, and two exact `WorkflowError` events with zero later-step completions. Regression used a default `make ups-4` policy-only launch and `make obs-test-light`; both expected policy definitions registered and the 100/10 test completed with 100/100, zero failures, and 100 durable completions. The fixture project was then stopped with `obs-down` while the separate Go project remained up.
