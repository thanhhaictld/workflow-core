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
