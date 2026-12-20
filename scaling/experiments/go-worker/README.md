# Workflow Core Go worker SDK

The experimental Go SDK runs activity handlers and native workflow decision handlers through the Hub's public mTLS gRPC and HTTPS endpoint. Each worker instance serves one Hub namespace and processes one lease at a time across its registered lanes. The Hub owns scheduling, durable state, timers, and inboxes.

| Package | Responsibility |
| --- | --- |
| `model` | Activity registrations, leased tasks, workflow snapshots and decision effects |
| `services` | Worker configuration, handler dispatch, lease renewal, reconnects and fenced completion |
| `internal/clients` | HTTPS requests, dual gRPC streams, and generated protocol bindings |
| `cmd/wfc-go-worker` | Runnable demo, environment configuration, sample activities and the portable sequence |

## Embed a worker

Use Go 1.23 or newer. Import `model` and `services` from the module at `github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker`. To use a local checkout from a separate application, add that module as a dependency and use a `replace` directive pointing to the checkout's `scaling/experiments/go-worker` directory.

```go
import (
    "context"
    "crypto/tls"

    "github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
    "github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/services"
)

func run(ctx context.Context, address, token string, tlsConfig *tls.Config) error {
    worker, err := services.NewWorker(services.Config{
        Address: address,
        Token: token,
        TLSConfig: tlsConfig,
        HubID: "my-hub",
        PartitionCount: 4,
    }, []model.Activity{{
        Type: "echo",
        Version: 1,
        Handle: func(_ context.Context, task model.Task) (any, error) {
            return task.Payload, nil
        },
    }}, nil)
    if err != nil {
        return err
    }
    return worker.Run(ctx)
}
```

Use the public worker address in `host:port` form, configure the Hub trust roots and worker certificate in `tlsConfig`, and set `PartitionCount` to the Hub's matching partition count. Cancel the parent context to stop the worker. Handlers should observe cancellation during long operations.

Set `WorkflowOnly` on an activity binding for external workflow activities. The handler receives the original JSON, including `__hubContext`, and returns the portable activity reply described in the [portable contracts](PORTABLE-CONTRACTS.md). Return business failures in that reply so the workflow can apply its retry policy. Returning a Go error leaves the task uncompleted.

To run a Go-native workflow, pass versioned `model.Workflow` registrations to `NewWorker`. Provide native definition metadata and a `Decide` handler that returns the next snapshot and its effects. The SDK selects the handler by definition ID and version and adds the lease fence and expected revision to each commit. The [portable sequence](cmd/wfc-go-worker/workflow.go) shows a durable timer, an external activity, and an event subscription.

## Run the demo

From this module directory, build the executable or run it with the existing `WFC_GO_ADDRESS`, `WFC_GO_TOKEN`, `WFC_GO_CA`, `WFC_GO_CERT`, and `WFC_GO_KEY` settings.

```sh
go build ./cmd/wfc-go-worker
go run ./cmd/wfc-go-worker
```

Set `WFC_GO_MIXED_WORKFLOW=true` on the Go worker and the .NET sample processors to exercise the cross-language activities. Set `WFC_GO_PORTABLE_WORKFLOW=true` on the Go worker to add the Go workflow definition and capability. The [portable contracts](PORTABLE-CONTRACTS.md) describe the workflow and wire values.

The processor renews accepted leases while work runs and cancels the handler context when the Hub rejects renewal or the local lease deadline expires. If a stream drops, the worker can replay its frozen commit over HTTPS. Before advertising capacity again, it closes both streams and obtains retirement proof for any unresolved grant.

## Verify and regenerate

Run `go test -race ./...` from the module directory. The generated bindings are checked in, so users can import and build the SDK with Go alone. If the shared Hub `worker.proto` changes, install `protoc` 31.1 and these Go plugins on your `PATH`, then run `bash generate.sh` and commit both regenerated Go bindings.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
```

The interoperability workflow uses an isolated two-Hub lab to verify standalone activities, both directions of mixed execution, process restart during a durable timer, affinity, and stale fencing across matching-owner failover. The fault harness uses `WFC_GO_TEST_ACTIVITY_DELAY` on a disposable worker to hold a lease long enough to observe renewal. See the [review](REVIEW.md) for local results and remaining limits.
