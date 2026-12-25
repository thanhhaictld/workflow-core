package sdk_test

import (
	"context"
	"crypto/tls"
	"testing"

	sdk "github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

func TestExternalApplicationCanConfigureAndRegisterWorker(t *testing.T) {
	worker, err := sdk.New(sdk.Config{
		Address: "hub.example:443", Token: "token", TLSConfig: &tls.Config{}, HubID: "orders", PartitionCount: 4,
	})
	if err != nil { t.Fatal(err) }
	if err := worker.RegisterActivity(sdk.Activity{
		Type: "echo", Version: 1,
		Handle: func(_ context.Context, task sdk.Task) (any, error) { return task.Payload, nil },
	}); err != nil { t.Fatal(err) }
	if err := worker.RegisterWorkflow(sdk.Workflow{
		DefinitionID: "orders-flow", Version: 1,
		Decide: func(_ context.Context, _ sdk.WorkflowRuntime) (sdk.WorkflowDecision, error) {
			return sdk.WorkflowDecision{Status: "Complete", Snapshot: map[string]any{}}, nil
		},
	}); err != nil { t.Fatal(err) }
	if err := worker.RegisterActivity(sdk.Activity{Type: "echo", Version: 1, Handle: func(context.Context, sdk.Task) (any, error) { return nil, nil }}); err == nil {
		t.Fatal("duplicate activity registration was accepted")
	}
}
