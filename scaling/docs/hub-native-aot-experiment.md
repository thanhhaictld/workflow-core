# Standalone Hub Native AOT experiment

This is an opt-in experiment against the standalone .NET 10 Hub Server. The
existing JIT container, Make targets and processor deployments remain unchanged.
The initial CI job is intentionally a diagnostic gate: publishing or starting
the executable may fail until compatibility changes are made.

## Acceptance criteria

- Linux x64 Native AOT publish succeeds, with actionable trimming/AOT and
  request-delegate generator diagnostics resolved rather than suppressed.
- Source-generated JSON handles HTTP, SSE and persistence payloads. Preserve
  wire formats, property casing, null behavior and durable commit hash/receipt
  compatibility across JIT and AOT, including rolling upgrades.
- PostgreSQL migrations, scheduler, task registration, matching, claims,
  heartbeat, completion, retry and timer paths function with native Hub.
- Existing JIT tests remain green; native Hub passes real workflow E2E and
  crash/graceful shutdown, lease fencing and processor reconnection tests.
- OTLP metrics, traces and optional logs work with telemetry enabled.
- Provide a separate native Docker target and opt-in Compose/Make configuration.
- Compare JIT and AOT with identical resources, database, flags and workload:
  cold start, RSS, image size, throughput, p95/p99, errors and failover recovery.
  Use 1k/16k/20k workloads where feasible; record exact environment and results.
- Do not merge or change the golden default until the owner reviews the experiment.

## Initial validation

The dedicated workflow publishes the Hub with Native AOT and generated binding
enabled, records compiler output, applies existing PostgreSQL migrations and
launches the native executable. It checks live/ready endpoints, authentication,
definitions and transport diagnostics. Subsequent commits must extend the
coverage to actual workflows and failover. A publish-only success does not
constitute AOT runtime compatibility.

Local baseline command (Linux, .NET 10 SDK, clang, zlib development headers):

    dotnet publish scaling/src/WorkflowCore.Hub.Server/WorkflowCore.Hub.Server.csproj -c Release -r linux-x64 -p:PublishAot=true -p:EnableRequestDelegateGenerator=true -p:EnableConfigurationBindingGenerator=true -p:TrimmerSingleWarn=false

## Baseline CI (3a71705)

Run [47881983058](https://github.com/thanhhaictld/workflow-core/actions/runs/47881983058): Linux x64 ELF publish and PostgreSQL migrations passed; native readiness repeatedly returned HTTP 500. Publish emitted IL2026/IL3050 for reflection serialization. Publish directory was 85 MiB (includes debug symbols and other files, not an image size). Existing .NET and distributed PostgreSQL CI passed. First corrective iteration adds generated HTTP/SSE contracts for the smoke and common worker paths; internal persistence serialization and remaining dynamic monitor responses still need migration and regression validation. Missing published definition steps are represented as JSON null instead of an undefined JsonElement that cannot be serialized.

## Persistence and HTTP follow-up

At a5c66c4, all eight CI workflows passed, including [native publish/startup](https://github.com/thanhhaictld/workflow-core/actions/runs/47886529217) and [distributed PostgreSQL](https://github.com/thanhhaictld/workflow-core/actions/runs/47886529172). No IL/RDG/SYSLIB diagnostics were observed in the retrieved native job log. This is not evidence of native workload or failover success. The next iteration replaces anonymous operations and matching-monitor projections with typed contracts, preserving the HTTP camelCase shape and empty policies array, and expands native smoke coverage. Full native workload, deployment and performance gates remain open.

## Legacy JIT load regression investigation

[Failed legacy arm](https://github.com/thanhhaictld/workflow-core/actions/runs/47938651109/job/147045967376) completed 973/1000 workflows in 360 seconds (2.70 workflows/s); the earlier passing legacy arm at a5c66c4 completed in 316.818 seconds (3.16/s). The failed run's uploaded full Hub log contains 39,516 successful grant retirement requests and 36,641 grant submissions, without HTTP 500 responses. Source inspection confirmed that the legacy multiplexed path classified HubClaimAdmissionDeferredException as an uncertain claim even though the exception is thrown before DB acquisition or transaction start. The corrective commit returns a definitive empty grant only for this pre-admission exception, preserving uncertain handling for real ambiguous outcomes. A deterministic saturated-admission regression test verifies empty grant, no uncertainty, and successful next claim. Whether this resolves the full workload timeout must be established by CI; no timeout, load count, or acceptance checks were changed.

## Opt-in native container

Use `make hub-aot-up` (after `make obs-setup` and configuring the environment file), `make hub-aot-logs`, and `make hub-aot-down`. The separate Compose project defaults to workflow-hub-aot; choose a free HUB_PORT in its environment file if a JIT stack is running. The override targets only the single Hub service, uses Linux amd64 and runtime-deps, and does not change the JIT image or existing Make targets. CI builds the image and checks readiness and authenticated operations. Container telemetry, workload and failover are not yet proven. The legacy JIT failure at d47858c completed 551/1000 workflows; the admission correction did not resolve the timeout. [Failed run](https://github.com/thanhhaictld/workflow-core/actions/runs/47964236211/job/147134021139).

## Native workload gate

The container smoke passed in [48002998126](https://github.com/thanhhaictld/workflow-core/actions/runs/48002998126). The new native executable candidate E2E reuses the existing JIT load harness, 1000 starts, four DB-free processor processes, the same 360-second limit and verification assertions. It runs before the container smoke and retains logs and report. This is a correctness gate, not yet a matched benchmark. The legacy JIT arm remains independently failing (0/1000 in [48002998379](https://github.com/thanhhaictld/workflow-core/actions/runs/48002998379)); cause not confirmed.
