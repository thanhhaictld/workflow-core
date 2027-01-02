# Workflow Core Monitor

The Monitor is the read-only web console for the distributed runtime. Its .NET
server proxies authenticated requests to the Hub; the browser never receives
the Hub bearer token. The Monitor and remote processors do not connect to
PostgreSQL. The Hub owns durable workflow state, scheduling, leases and the
database connection.

The console keeps the workflow feed, Hub workflow detail and history, published
definition catalog, affinity diagnostics, Hub overview, operations dashboard,
SPA routing and explicit backend error states. Missing data and unavailable
Hub or Prometheus services stay visible as errors or unavailable values.

The UI is React 19, Vite, Tailwind CSS v4 and Lucide. Its color tokens and
dashboard layout adapt the MIT-licensed
[Shadcn Studio AdminCN Free](https://github.com/shadcnstudio/shadcn-nextjs-admincn-admin-template-free).
The full upstream template and its unrelated CRM, mail and calendar pages are
not included. NexaCRM is a visual reference only; its paid source is not used.

## Run locally

Use PowerShell 7 from the repository root. The development script provisions
the dedicated local PostgreSQL service for the Hub, applies ordered SQL
migrations, and starts the Hub, sample processor, Monitor and UI:

```powershell
$env:WFC_HUB_AUTH_TOKEN = 'choose-a-local-token-with-at-least-24-characters'
pwsh -NoProfile -File ./scripts/dev.ps1 bootstrap
pwsh -NoProfile -File ./scripts/dev.ps1 up
```

The Hub uses the local database. The provisioner processor and Monitor inherit
the Hub URL and token only; neither receives `WFC_PG`. The Monitor server
defaults to `http://127.0.0.1:5000` and the UI to
`http://127.0.0.1:3000/workflows`. Use `pwsh ./scripts/dev.ps1 help` for
individual `hub`, `processor`, `monitor`, `ui`, database and build commands.

To run the services separately, start a Hub with PostgreSQL already migrated,
register definitions with a provisioner, then start the Monitor and UI:

```powershell
$env:WFC_HUB_AUTH_TOKEN = 'choose-a-local-token-with-at-least-24-characters'
$env:WFC_HUB_URL = 'http://127.0.0.1:5100'
pwsh ./scripts/dev.ps1 hub
```

In separate shells, use `pwsh ./scripts/dev.ps1 processor`,
`pwsh ./scripts/dev.ps1 monitor`, and `pwsh ./scripts/dev.ps1 ui`. The Monitor
reads `WORKFLOW_HUB_URL` and `WORKFLOW_HUB_TOKEN`; the script copies the Hub
URL and token into those Monitor-only variables. Do not set the Hub token in a
`VITE_` browser variable.

Prerequisites are .NET SDK 10, Node.js 22 or later, Corepack, PowerShell 7,
and Docker Compose v2 for the local PostgreSQL service. Development credentials
are not suitable for production.

## Configuration and deployment

Set these variables on the Monitor server:

| Variable | Purpose |
| --- | --- |
| `WORKFLOW_HUB_URL` | Hub base URL, such as `http://hub:5100`. |
| `WORKFLOW_HUB_TOKEN` | Bearer token accepted by the Hub. Keep it server-side. |
| `WORKFLOW_PROMETHEUS_URL` | Optional Prometheus base URL for process metrics. |
| `WORKFLOW_HUB_QUERIES_ENABLED` | Set to `false` to disable Hub query views during telemetry-only runs. |

`/health/ready` checks the configured Hub diagnostics endpoint and returns
503 when the Hub is missing, unreachable or rejects the request. Prometheus is
optional and does not affect readiness. Hub queries disabled by configuration
return a visible 503 for Hub views; the Operations page can still show
Prometheus metrics.

For the observability deployment, follow
[`deploy/observability/README.md`](../deploy/observability/README.md). The
Compose service builds the same Monitor and passes its Hub URL, token and
optional Prometheus URL as server environment variables. Only the Hub service
receives PostgreSQL credentials.

## API routes

The Monitor server exposes the SPA and these Hub-backed routes:

| Route | Purpose |
| --- | --- |
| `GET /api/workflow-feed` | Filtered, paginated Hub workflow feed and overview. |
| `GET /api/hub-workflows/{id}` | Hub workflow, history, trace, definition and native runtime detail. |
| `GET /api/hub-definitions` | Published Hub definitions. |
| `GET /api/hub-affinity` | Hub worker affinity diagnostics. |
| `GET /api/hub-overview` | Hub diagnostics and recent runs. |
| `GET /api/operations` | Hub operations data and optional Prometheus process metrics. |
| `GET /health/ready` | Authenticated Hub dependency readiness. |

The local workflow start, event publication, management, EF monitoring and
definition archive routes have been retired. Submit workflows, publish events
and manage workflow status through Hub APIs and SDKs. The Monitor only displays
Hub data.

## Build and checks

From `monitor/`:

```bash
corepack pnpm install --frozen-lockfile
corepack pnpm run check-types
corepack pnpm run test:topology
corepack pnpm run build
```

From the repository root, build the .NET Monitor host with:

```powershell
dotnet build monitor/api/WorkflowCore.Monitor.Api.csproj -c Release
```

## Attribution

Shadcn Studio AdminCN Free, MIT License:
https://github.com/shadcnstudio/shadcn-nextjs-admincn-admin-template-free

This Monitor adapts the free template's public theme conventions. It does not
redistribute NexaCRM or imply affiliation with Shadcn Studio.
