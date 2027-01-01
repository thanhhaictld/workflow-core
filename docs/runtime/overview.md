# Distributed workflow runtime

The runtime coordinates workflow execution across independent processors. It
owns durable workflow state, scheduling, task assignment, leases, retries and
execution history. Worker processes use REST and SSE or the supported SDK
transport. They do not connect to PostgreSQL directly.

## Repository boundaries

- `src/core/` contains workflow data structures, the DSL, evaluation engine,
  providers and extensions.
- `src/runtime/` contains the Hub, gateway, scheduler and PostgreSQL runtime.
- `src/protocol/` contains the shared transport schema, fixtures and .NET
  generated protocol project.
- `sdk/` contains the .NET and Go authoring and worker SDKs.
- `samples/` contains core and distributed examples.
- `tests/` contains core and runtime tests.
- `monitor/`, `migrations/` and `deploy/` contain the monitoring app,
  database migrations and operational configurations.

## Current status

The distributed runtime is experimental. Read the
[current runtime guide](current-runtime.md) for implemented behavior and limits.
The [implementation guide](hub-remote-scheduler-implementation.md) and
[runtime documentation index](README.md) cover contracts, operations and
verification. Historical proposals in this directory may describe plans that
have since changed. Verify implementation claims against source and tests.

For local development, use `pwsh -NoProfile -File ./scripts/dev.ps1 help`.
For the observability stack, begin with
[`deploy/observability/README.md`](../../deploy/observability/README.md).
