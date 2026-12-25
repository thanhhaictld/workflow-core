# .NET workflow with a Go activity

This sample uses the existing Hub REST/gRPC capabilities and the offboarding
processor lab. The .NET processor publishes `dotnet-calls-go` and its external
`workflow-double` activity contract when `WFC_GO_MIXED_WORKFLOW=true`. A Go SDK
worker publishes that activity over the public mTLS worker endpoint. Hub stays
responsible for scheduling, workflow state, leases, retries, and durable history;
neither worker connects to PostgreSQL.

## Run the real sample

Create the observability environment file first if this checkout has none, then
start an isolated four-processor Compose project. The Makefile default for
`OBS_ENV_FILE` is `scaling/observability/.env`; `OWNER_PROJECT` is blank by
default and the launcher derives a unique name. Set a stable project name so
the certificate directory is predictable. With `OWNER_PORT_BASE=0` (the
default), listener ports come from the env file; its shipped defaults are Hub
`5100`, load balancer `5110`, and worker TLS `5443`.

```powershell
make obs-setup
$env:OWNER_PROJECT = 'wfc-go-sdk-lab'
$env:OBS_ENV_FILE = 'scaling/observability/.env'
$env:WFC_GO_MIXED_WORKFLOW = 'true'
make ups-4
```

In a second terminal, use the generated connectivity certificate files and Hub
token to run the Go worker. The four-partition Go namespace is `go-experiment`.
The certificate launcher writes files under
`artifacts/connectivity-certs/<OWNER_PROJECT>/`:

```powershell
$env:WFC_GO_ADDRESS = 'localhost:5443'
$env:WFC_GO_TOKEN = 'lab-worker-only-token-not-for-production-01'
$env:WFC_GO_CA = 'artifacts/connectivity-certs/wfc-go-sdk-lab/ca.crt'
$env:WFC_GO_CERT = 'artifacts/connectivity-certs/wfc-go-sdk-lab/client.crt'
$env:WFC_GO_KEY = 'artifacts/connectivity-certs/wfc-go-sdk-lab/client.key'
$env:WFC_GO_MIXED_WORKFLOW = 'true'
go -C scaling/sdk/go run ./cmd/wfc-go-worker
```

From a third terminal, submit and verify an actual run:

```powershell
$env:WFC_HUB_URL = 'http://127.0.0.1:5110'
$env:WFC_HUB_AUTH_TOKEN = 'local-workflow-hub-telemetry-change-this-2026'
pwsh -NoProfile -File scaling/samples/multi-language/verify.ps1
```

Use the corresponding token and port values from `OBS_ENV_FILE` if they differ
from the shipped defaults.

The script starts a versioned workflow with input `value: 21`, waits for the
native durable runtime to finish, and asserts persisted output `doubled: 42`
and `runtime: "go"`. The Hub history and trace endpoints show the external
activity dispatch and attempt. A successful REST response without a completed
runtime is not counted as a pass.

## Conformance checks

From the repository root, run:

```powershell
go -C scaling/sdk/go test ./...
dotnet test scaling/tests/WorkflowCore.Scaling.PostgreSQL.Tests/WorkflowCore.Scaling.PostgreSQL.Tests.csproj -c Release --filter FullyQualifiedName~PortableFixtureRestoresOpaqueKeysAndExactIntegers
```

The Go fixture test and .NET portable fixture test both read
`scaling/protocol/portable-contract.json`. The CI workflow runs Go race tests and
the .NET test suite. To check generated Go bindings, install protoc 31.1 and the
versions in the SDK README, then run `bash scaling/sdk/go/generate.sh` from a
Bash shell and require a clean diff in `scaling/sdk/go/internal/clients/wire`.
The full build command is `dotnet build scaling/WorkflowCore.Scaling.slnx -c Release`.
