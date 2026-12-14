package main

import (
	"encoding/json"
	"testing"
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
			reply, err := handleMixed(task{WorkflowID: "workflow", Payload: payload})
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
			if _, err := handleMixed(task{WorkflowID: "other-workflow", Payload: payload}); err == nil {
				t.Fatal("accepted unrelated workflow context")
			}
		})
	}
}
