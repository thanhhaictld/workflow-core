# Distributed Workflow Core

The supported master runtime is the standalone Hub, partition-owned candidate matching, fenced PostgreSQL claims and native processor execution over multiplexed SSE. See [current runtime](docs/current-runtime.md), [native workflow contracts](docs/hub-native-fluent-runtime.md) and the [documentation index](docs/README.md).

## Run and validate

```bash
make obs-setup
# Edit scaling/observability/.env for local credentials.
make ups-16
make obs-test-light
make obs-matcher-failover
```

For a lightweight local Hub + native Provisioner + monitor, set a local WFC_HUB_AUTH_TOKEN and use `pwsh -NoProfile -File scripts/dev.ps1 up`. See [monitor setup](monitor/README.md). Only Hub infrastructure receives PostgreSQL credentials. The native Provisioner registers application workflow code and activities.

```bash
dotnet build scaling/WorkflowCore.Scaling.slnx -c Release
dotnet test scaling/tests/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release
```

Set WFC_TEST_PG to an isolated PostgreSQL database and apply the SQL migrations before integration tests. The test project name is retained to avoid breaking existing CI/tooling; it tests the Hub runtime.

The direct-database runtime and its EF-backed sample API are retired. The upstream Workflow Core providers under src/ are unaffected. Historical migration files and existing data are intentionally preserved. Read the [retirement decision](docs/retire-direct-postgres-runtime.md) before upgrading a deployment with legacy runs. For the historical architecture, use Git history and the archived engineering documents, not the old setup commands.

At-least-once external effects require idempotent activity handlers. Development performance and failover checks do not establish production readiness.
