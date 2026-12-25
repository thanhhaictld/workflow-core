# Workflow Core Go worker SDK

The Go SDK runs activity handlers and native workflow decision handlers through the Hub's public mTLS gRPC and HTTPS endpoint. Each worker instance serves one Hub namespace and offers credits across matching partitions concurrently. By default it runs up to eight workflow decisions and one activity concurrently. Set `Config.WorkflowConcurrency` to 1–256 to override the workflow limit. Handlers and codecs must synchronize access to shared mutable state. The Hub owns scheduling, durable state, timers, and inboxes.

| Package | Responsibility |
| --- | --- |
| `sdk` | Public worker configuration, versioned activity/workflow registration and handlers |
| `internal/` | Transport, leases, dispatch and wire bindings, hidden from external modules |
| `cmd/wfc-go-worker` | Runnable demo, environment configuration, sample activities and the portable sequence |

## Embed a worker

Use Go 1.23 or newer. Import the public `sdk` package from `github.com/thanhhaictld/workflow-core/scaling/sdk/go`. To use a local checkout from a separate application, add that module as a dependency and use a `replace` directive pointing to the checkout's `scaling/sdk/go` directory.

```go
import (
    "context"
    "crypto/tls"

    "github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

func run(ctx context.Context, address, token string, tlsConfig *tls.Config) error {
    worker, err := sdk.New(sdk.Config{
        Address: address, Token: token, TLSConfig: tlsConfig,
        HubID: "my-hub", PartitionCount: 4,
    })
    if err != nil { return err }
    if err := worker.RegisterActivity(sdk.Activity{
        Type: "echo", Version: 1,
        Handle: func(_ context.Context, task sdk.Task) (any, error) { return task.Payload, nil },
    }); err != nil { return err }
    return worker.Run(ctx)
}
```

Use the public worker address in `host:port` form, configure the Hub trust roots and worker certificate in `tlsConfig`, and set `PartitionCount` to the Hub's matching partition count. Cancel the parent context to stop the worker. Handlers should observe cancellation during long operations.

Set `WorkflowOnly` on an activity binding for external workflow activities. The handler receives the original JSON, including `__hubContext`, and returns the portable activity reply described in the [portable contracts](PORTABLE-CONTRACTS.md). Return business failures in that reply so the workflow can apply its retry policy. Returning a Go error leaves the task uncompleted.

To run a Go-native workflow, register versioned `sdk.Workflow` values with `Worker.RegisterWorkflow`. Provide native definition metadata and a `Decide` handler that returns the next snapshot and its effects. The SDK selects the handler by definition ID and version and adds the lease fence and expected revision to each commit. The [portable sequence](cmd/wfc-go-worker/workflow.go) shows a durable timer, an external activity, and an event subscription.

### Sequential local workflow builder

`NewWorkflow[T]` builds a typed local sequence that compiles to the same `sdk.Workflow`/`Decide` contract. Each decision runs at most one step and returns the next snapshot, so a successful step is committed before the next starts. A step error records durable failure history and schedules a one-minute retry at that step. `Build` returns a definition error before registration.

```go
import (
    "context"
    "errors"

    "github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

type AccountState struct {
    AccountID string `json:"accountId"`
    Closed    bool   `json:"closed"`
}

func registerAccountWorkflow(worker *sdk.Worker) error {
    workflow, err := sdk.NewWorkflow[AccountState]("close-account", 1).
        StartWith("Validate account", func(ctx context.Context, state *AccountState) error {
            if err := ctx.Err(); err != nil { return err }
            if state.AccountID == "" { return errors.New("accountId is required") }
            return nil
        }).
        Then("Close account", func(_ context.Context, state *AccountState) error {
            state.Closed = true
            return nil
        }).
        Build()
    if err != nil { return err }
    return worker.RegisterWorkflow(workflow)
}
```

By default, the builder publishes native metadata from the definition and snapshots `{format, step, attempt, data}` with format `workflow-core/go-fluent/v1`; `data` is initialized from workflow input. Use `WithRuntimeKind`, `WithSnapshotFormat`, and `WithInput` to preserve existing registration and input behavior while retaining the default snapshot envelope. For a different persisted schema, use `BuildWithSnapshot` with a `SnapshotCodec[T]`. Built definitions copy their step list and can be reused across runs. Local code still runs at least once: if a process stops after a side effect but before the Hub commits that step's snapshot, the step may run again. Make external side effects idempotent. This phase does not add branches, parallel steps, signals, subworkflows, or remote activity dispatch.

Native workflow history entries may include an optional `Payload` for durable error details and pointer transitions; the Hub persists it with the other history fields in the same fenced commit.

## Run the demo

From this module directory, build the executable or run it with the existing `WFC_GO_ADDRESS`, `WFC_GO_TOKEN`, `WFC_GO_CA`, `WFC_GO_CERT`, and `WFC_GO_KEY` settings.

```sh
go build ./cmd/wfc-go-worker
go run ./cmd/wfc-go-worker
```

Set `WFC_GO_MIXED_WORKFLOW=true` on the Go worker and the .NET sample processors to exercise the cross-language activities. Set `WFC_GO_PORTABLE_WORKFLOW=true` on the Go worker to add the Go workflow definition and capability. The [portable contracts](../../protocol/README.md) describe the workflow and wire values.

The processor renews accepted leases while work runs and cancels the handler context when the Hub rejects renewal or the local lease deadline expires. If a stream drops, the worker can replay its frozen commit over HTTPS. Before advertising capacity again, it closes both streams and obtains retirement proof for any unresolved grant.

## Verify and regenerate

Run `go test ./...` from the module directory (`go test -race ./...` where cgo is available). The generated bindings are checked in, so users can import and build the SDK with Go alone. If the shared `scaling/protocol/worker.proto` changes, install `protoc` 31.1 and these Go plugins on your `PATH`, then run `bash generate.sh` and commit both regenerated Go bindings.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
```

The interoperability workflow uses an isolated two-Hub lab to verify standalone activities, both directions of mixed execution, process restart during a durable timer, affinity, and stale fencing across matching-owner failover. The fault harness uses `WFC_GO_TEST_ACTIVITY_DELAY` on a disposable worker to hold a lease long enough to observe renewal. See the [review](REVIEW.md) for local results and remaining limits.
