package main

import (
	"encoding/json"
	"testing"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

func TestMixedActivityReply(t *testing.T) {
	for _, test := range []struct {
		name      string
		retries   int
		wantError bool
	}{
		{"initial failure", 0, true},
		{"retry succeeds", 1, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload, err := json.Marshal(map[string]any{
				"value":     21,
				"failFirst": true,
				"__hubContext": map[string]any{
					"dispatchKey": "pointer:dispatch", "workflowId": "workflow",
					"definitionId": "mixed-double", "version": 1,
					"pointer": map[string]any{"retryCount": test.retries},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			reply, err := handleMixed(model.Task{WorkflowID: "workflow", Payload: payload})
			if err != nil || reply.DispatchKey != "pointer:dispatch" {
				t.Fatalf("reply %+v, error %v", reply, err)
			}
			if test.wantError {
				if reply.Error == nil || reply.Outputs != nil || reply.Result != nil {
					t.Fatalf("unexpected failure reply %+v", reply)
				}
			} else if reply.Error != nil || reply.Result == nil || !reply.Result.Proceed ||
				reply.Outputs == nil || *reply.Outputs != (mixedOutput{Doubled: 42, Runtime: "go"}) {
				t.Fatalf("unexpected success reply %+v", reply)
			}
			if _, err := handleMixed(model.Task{WorkflowID: "other-workflow", Payload: payload}); err == nil {
				t.Fatal("accepted unrelated workflow context")
			}
		})
	}
}

func TestMixedActivityUsesExactInputKeys(t *testing.T) {
	const hubContext = `,"__hubContext":{"workflowId":"w","dispatchKey":"d","definitionId":"demo","version":1,"pointer":{"retryCount":0}}}`
	job := model.Task{WorkflowID: "w"}
	for _, input := range []string{`{"Value":2,"failFirst":false`, `{"value":"bad","failFirst":true`, `{"value":2,"FailFirst":false`, `{"value":null,"failFirst":true`} {
		job.Payload = json.RawMessage(input + hubContext)
		reply, err := handleMixed(job)
		if err != nil || reply.Error == nil || reply.DispatchKey != "d" || reply.Result != nil || reply.Outputs != nil {
			t.Fatalf("invalid failure %+v: %v", reply, err)
		}
	}
	job.Payload = json.RawMessage(`{"value":21,"Value":1,"failFirst":false` + hubContext)
	reply, err := handleMixed(job)
	if err != nil || reply.Outputs == nil || reply.Outputs.Doubled != 42 {
		t.Fatalf("dispatch %+v: %v", reply, err)
	}
}
