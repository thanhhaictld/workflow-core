# Go offboarding processor and Compose launch plan

**Proposed.** The commands below are implementation targets. The existing
`make ups-4` and `make ups-16` keep their current behavior.

## Goal and scope

Run four dedicated Go processor containers against the same distributed Hub
infrastructure used by `ups-4`. Submit the existing offboarding workload and
verify durable completion. The sample is synthetic and performs no tenant deletion.

The [.NET reference](../../samples/offboarding/dotnet/WorkflowCore.Offboarding.Processor/OffboardingWorkflow.cs)
defines the behavior. The [owner recovery overlay](../../deploy/observability/compose.owner-recovery.yaml)
sets `POLICY_BENCHMARK_ONLY=true`, so today's `ups-4` skips offboarding.
Its policy readiness check and `obs-test-light` cannot validate this sample.

Use a separate Compose project and PostgreSQL volume for Go. The same workflow
ID and version will have a Go-owned snapshot format. Never allow both processors
to claim this definition in one Hub. Cross-runtime takeover, policy activities
and performance parity are outside this first release. Phase 1 of the Go fluent
builder is implemented in `sdk/go`; the sample uses sequential local
steps and preserves its existing snapshot format. Branches, signals,
subworkflows, parallel execution, remote activity dispatch, and cross-runtime
snapshot takeover remain out of scope.

## Proposed operator runbook

Install GNU Make, PowerShell 7, Docker with Compose v2, Python 3 and OpenSSL.
Build Go inside Docker. For local Go tests use Go 1.23 or newer.
Run from the repository root.

```sh
make obs-setup
# Configure the token and password in deploy/observability/.env once.
make go-obs-config
make go-ups-4
make go-obs-ps
make go-obs-test-light
make go-obs-test
make go-obs-logs
make go-obs-down
```

Use a worktree-specific Go project name and a distinct default
`GO_PORT_BASE=15100`. Reuse the launcher's offsets for Hub LB (15110),
worker LB (15111), Grafana (15120), monitor (15121) and Prometheus (15130).
Print resolved URLs after startup. Keep the same project and port overrides
across commands. Down preserves volumes. Never require a clean or reset.

## 1. Implement the sample

- Add `samples/offboarding/go/` with `go.mod`, `go.sum`, `main.go`,
  `workflow.go`, tests, Dockerfile and README. Require the local public
  [Go SDK](../../sdk/go/README.md) via `replace` pointing to `../../../sdk/go`.
  Leave the interoperability demo independent.
- Register only `offboarding/tenant-offboarding-fast` v1, native mode, three
  named steps. Accept the k6 JSON key `tenantId` and the .NET spelling
  `TenantId`. Preserve the original nonblank value. Ignore supplied success
  flags. Validate, revoke access, then remove resources locally in one decision
  for a fresh valid input. Return `Complete` with `Runnable=false`, all three
  flags true, ordered step history and no timers, activities or subscriptions.
- Before coding the failure path, capture .NET success and invalid-input
  fixtures from an isolated offboarding-enabled run. Record output casing,
  step IDs, history events, retry timing and status for missing, null, empty
  and whitespace IDs. Match the observed handling of `TenantId is required`
  durably. A Go handler error alone leaves the lease unfinished. Test that
  invalid input never runs the later steps.
- Version the snapshot as `go-offboarding/v1`. Check the monitor and k6
  readers against its data shape. Reject unknown formats without overwriting
  state. Honor cancellation and leave lease renewal, fencing, revision
  checks and commit replay to the SDK.
- Resolve partition counts explicitly. The .NET definition requests 64,
  while [golden.mk](../../deploy/observability/golden.mk) sets four matching partitions.
  The [Go registry](../../sdk/go/internal/services/registry.go) currently uses
  one value for both. Start with four for both in the isolated lab. Verify
  registration and routing across all four. For a 64-partition comparison,
  first separate definition partitions from matching partitions in the SDK
  with a backward-compatible default and routing tests.
- Start with one SDK worker per container. Four replicas with eight slots each allow up to 32 concurrent
  workflow leases. The golden .NET setting is eight workflow workers per replica.
  Record effective concurrency in test output. Defer throughput comparisons
  until both runtimes run offboarding with equivalent capacity and partitioning.

## 2. Package and connect

- Build from the repository root with a pinned Go builder and minimal runtime
  image. Copy only the sample and SDK, cache module downloads, build with
  `CGO_ENABLED=0`, run as non-root and cancel on SIGTERM. Keep credentials
  outside the image.
- Add `deploy/observability/compose.go-offboarding.yaml` last, after
  `compose.connectivity.yaml`. Define a separate `go-processor` service on
  the workers network with a restart policy, four scalable replicas and no
  fixed container name. Exclude the .NET processor profile in Go mode.
  Route `k6-offboarding` through `http://hub-lb:5100`. Keep the two Hubs,
  PostgreSQL, ordered migrations, load balancers, monitor and telemetry stack.
- Pass `WFC_GO_ADDRESS=worker-lb:443`, `WFC_GO_TOKEN` from the shared lab
  worker token, and `WFC_GO_CA`, `WFC_GO_CERT`, `WFC_GO_KEY` pointing to
  read-only CA, client certificate and client key files. Use the Hub's
  matching partition setting. Verify TLS server identity and client auth.
  Do not pass database credentials, admin tokens or peer secrets.
- Update [certificate generation](../../deploy/observability/benchmark/connectivity_certs.py).
  Currently the client directory contains PFX and CA files. Stage matching
  PEM files in a dedicated Go client directory, including on cached runs.
  Validate expiration, key pairing and non-root readability. Mount only
  these three files. Never mount the CA signing key or entire cert tree.

## 3. Integrate the launcher

- Add Go targets to the root Makefile help, phony list and golden defaults.
  Extend [owner-recovery.ps1](../../scripts/owner-recovery.ps1) with an
  explicit processor mode defaulting to .NET. Select project, port base,
  service, profiles, overlay, readiness and load command by mode. Ensure
  config, ps, logs and down use the identical selection. Reject incompatible
  transport settings or attempts to reuse the .NET project.
- Go mode selects distributed gRPC, `offboarding-k6` and the Go service.
  Build Hubs, monitor and Go image. Start dependencies, stop existing Go
  workers and Hubs in that project, run migrations once, then start both
  Hubs, load balancers and monitor. Scale `go-processor=4`.
- Replace the policy wait in Go mode with bounded checks for four live
  worker sessions, the expected native definition via `/api/hub/definitions`
  and one uniquely identified end-to-end canary. Persisted metadata alone
  can survive a worker outage. Fail startup on timeout with actionable logs
  and no credentials. Redact secrets from config output.

## 4. Prove the result

| Check | Acceptance criterion |
| --- | --- |
| Go unit tests | Run `go test ./...` separately in the SDK and sample modules. Cover valid and invalid input, history, cancellation and incompatible snapshots. |
| Compose configuration | Render both modes. Assert distinct projects, ports and volumes, workers-only networking, correct image and no .NET processor in Go mode. |
| Fresh and repeated launch | Four Go replicas become ready. A second launch reuses certificates and preserves existing workflow history. |
| Smoke and load | Run [existing k6](../../deploy/observability/k6/offboarding-unconstrained.js) with unique run IDs, 100 starts / 10 VUs and 1,000 starts / 100 VUs. Require all accepted and complete, zero failed or pending, and nonzero exit on timeout. Remove the stale eight-container hint. |
| Durable audit | Verify final tenant ID, all flags, ordered steps, zero external dispatches and one completion per workflow. Check invalid input separately against the .NET fixture. |
| Recovery | Stop a Go replica during load, restore it and verify eventual completion with no duplicate committed steps. Confirm a stale registration cannot satisfy readiness with all workers stopped. |
| Regression | Verify normal `make ups-4` still registers policy workflows and passes `make obs-test-light`. Verify `make go-obs-down` leaves the .NET stack untouched. |

Document the commands, actual capacity, ports, certificate troubleshooting
and any gaps in Go-specific telemetry in the sample README. Publish run
counts and recovery results only after exercising the Docker stack.
