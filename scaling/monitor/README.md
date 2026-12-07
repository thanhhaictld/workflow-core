# Workflow Core Monitor

The Next.js monitor reads workflow runs, history, definitions and operations through the Hub-native HTTP APIs and Prometheus. The retired direct-PostgreSQL monitor API is not required. The UI does not need PostgreSQL credentials.

## Local development

Install .NET SDK 10, Node.js 22+, Corepack, Docker Compose and PowerShell 7. From the repository root, set a disposable local Hub token (24+ characters):

```powershell
$env:WFC_HUB_AUTH_TOKEN = 'local-development-token-change-me'
pwsh -NoProfile -File scripts/dev.ps1 up
```

This starts PostgreSQL, applies the ordered SQL migrations, launches the standalone Hub and the native Provisioner, and starts the monitor. Only the Hub process receives the database connection string. Defaults: Hub http://127.0.0.1:5100 and monitor http://127.0.0.1:3002/workflows. Use `-HubPort`, `-PgPort` and `-UiPort` to override ports.

For a full telemetry and load-testing environment:

```bash
make obs-setup
# Edit scaling/observability/.env before launch.
make ups-16
make obs-test-light
```

See [observability](../observability/README.md) for the Compose endpoints. For the Hub-only native sample, use [native authoring](../docs/hub-native-fluent-runtime.md). The old seed/approve demo commands and legacy monitor API endpoints are retired.

## Monitor configuration

For a standalone UI, copy .env.example to .env.local and configure WORKFLOW_HUB_URL, WORKFLOW_HUB_TOKEN and WORKFLOW_PROMETHEUS_URL on the server. Do not expose Hub credentials in browser-visible variables. WORKFLOW_HUB_QUERIES_ENABLED=false disables Hub read queries during performance tests while leaving Operations telemetry available.

The UI shows persisted workflow snapshots, execution pointers, activity dispatches, lease attempts and timer windows; it does not substitute fake data when the Hub is unreachable. The local UI and credentials are not production security configuration.

## Checks

```bash
corepack pnpm install --frozen-lockfile
corepack pnpm run check-types
corepack pnpm run test:topology
corepack pnpm run build
```

Run these from scaling/monitor. See [retirement notes](../docs/retire-direct-postgres-runtime.md) for migration and compatibility boundaries.
