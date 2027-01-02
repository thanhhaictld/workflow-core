# Project guidance

This repository is an independent distributed workflow platform built from the
Workflow Core engine. It does not target synchronization with upstream
Workflow Core.

## Commit and PR lint

- Write every Git commit subject and PR title as a Conventional Commit.
  Use a lowercase type, an optional scope in parentheses, an optional `!`,
  then a colon, one space and a concise imperative description.
- Allowed types are `feat`, `fix`, `perf`, `revert`, `docs`, `style`, `refactor`,
  `test`, `build`, `ci` and `chore`. Match the actual change. Examples include
  `fix(hub): renew worker leases` and `docs: explain preview releases`.
  Mark incompatible changes with `!`, as in `feat(sdk)!: remove the legacy client`,
  and explain the migration in the body.
- Before committing or opening a PR, check the subject or title against
  [the PR title pattern](.github/workflows/pr-title.yml). CI lints PR titles
  targeting `master`. Check individual commit subjects yourself.
- Preserve the Conventional Commit title when squash merging. Release Please
  reads the resulting commit on `master` to determine release contents.
  Leave routine version bumps, changelog updates and both Git tags to the
  [release workflows](docs/release-preview.md).

## Where to look

- `src/core/` contains workflow data structures, DSL, execution engine,
  providers and extensions.
- `src/runtime/` contains the Hub, gateway, management, scheduling, telemetry
  and PostgreSQL runtime.
- `src/protocol/` contains the shared worker protocol and its .NET project.
- `sdk/dotnet/` and `sdk/go/` contain the language SDKs.
- `samples/` contains core samples, distributed onboarding and offboarding,
  and the mixed-language example.
- `tests/core/` contains Core and provider tests. `tests/runtime/` contains
  PostgreSQL runtime integration tests. `tests/e2e/` documents cross-component
  verification ownership.
- `monitor/` contains the React monitoring app and .NET API host.
- `migrations/` contains ordered PostgreSQL migrations. `deploy/` contains
  Compose files and observability configuration. `scripts/dev.ps1` manages
  the local development stack.
- `benchmarks/` contains benchmark reports and captured evidence. Maintained
  performance runners live in `tools/perf/`; generated output goes under the
  ignored `artifacts/perf/` directory.
- `docs/runtime/README.md` indexes runtime design and operating guides.
  Historical design documents can describe proposals that are not implemented.
  Check source and tests before relying on a capability.

## Runtime constraints

- The PostgreSQL runtime uses Workflow Core's executor with a separate durable
  work ledger. Do not run legacy background consumers alongside
  `DistributedWorkPump` or use legacy host start and event APIs for that
  runtime.
- Preserve transactional state changes, lease fencing, retries and durable
  history when changing execution or scheduling. External side effects are at
  least once and require idempotency or reconciliation.
- Keep the Hub gateway generic. The embedded scheduler is Hub infrastructure
  with database access. Remote processors and provisioners use REST/SSE and do
  not access PostgreSQL directly.
- Remote execution supports a sequential Activity/Delay slice. Check current
  code before relying on branches, signals, subworkflows or other constructs.
- Treat the sample API, development bearer token and observability stack as
  development facilities. Do not assume production authentication, tenant
  isolation or production readiness.
- Preserve existing data when changing migrations. Review migration order,
  matching tests and deployment scripts. Do not reset a database as routine
  verification.
- The monitor uses real backend data. Keep missing data, uncertain attempts
  and backend failures visible rather than substituting invented results.

## Build and verify

Run from the repository root unless noted otherwise. Use .NET SDK 10 for the
platform, Go 1.23 or later for the Go SDK, Node.js 22 or later for the monitor,
and PowerShell 7 for the development script.

```powershell
dotnet build WorkflowCore.slnx -c Release
dotnet test tests/core/WorkflowCore.UnitTests/WorkflowCore.UnitTests.csproj -c Release
dotnet test tests/runtime/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release
pwsh -NoProfile -File ./scripts/dev.ps1 help
```

Runtime database tests require `WFC_TEST_PG` and a configured schema. Some
tests return without exercising PostgreSQL when the variable is unset. The
local Docker setup and schema provisioning are documented in
`monitor/README.md` and `scripts/dev.ps1`. Do not reset an existing database
as a routine check.

For the monitor, run these commands from `monitor/`:

```powershell
corepack pnpm run check-types
corepack pnpm run test:topology
corepack pnpm run build
```

Choose checks that cover changed behavior, including integration tests for
database and concurrency changes. Report checks that could not run and their
prerequisites.
