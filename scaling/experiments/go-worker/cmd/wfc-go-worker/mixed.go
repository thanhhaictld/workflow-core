package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

const mixedActivity = "workflow-double"

var mixedContract = map[string]any{
	"portableContractVersion": 1,
	"inputs": []map[string]string{
		{"name": "value", "type": "integer"},
		{"name": "failFirst", "type": "boolean"},
	},
	"outputs": []map[string]string{
		{"name": "doubled", "type": "integer"},
		{"name": "runtime", "type": "string"},
	},
}

type mixedReply struct {
	DispatchKey string            `json:"dispatchKey"`
	Outputs     *mixedOutput      `json:"outputs"`
	Result      *completionResult `json:"result"`
	Error       *string           `json:"error"`
}

type mixedOutput struct {
	Doubled int64  `json:"doubled"`
	Runtime string `json:"runtime"`
}

type completionResult struct {
	Proceed bool `json:"proceed"`
}

func mixedBinding(replay bool) model.Activity {
	return model.Activity{
		Type: mixedActivity, Version: 1, Contract: mixedContract, WorkflowOnly: true,
		Handle:                 func(_ context.Context, t model.Task) (any, error) { return handleMixed(t) },
		VerifyCompletionReplay: replay,
	}
}

func handleMixed(t model.Task) (mixedReply, error) {
	// Decode application fields by exact key. Struct matching in encoding/json
	// would let a differently cased field override the declared value.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(t.Payload, &fields); err != nil {
		return mixedReply{}, err
	}
	var metadata struct {
		DispatchKey  string
		WorkflowID   string
		DefinitionID string
		Version      int
		Pointer      struct{ RetryCount *int }
	}
	if err := json.Unmarshal(fields["__hubContext"], &metadata); err != nil {
		return mixedReply{}, err
	}
	if t.WorkflowID == "" || t.WorkflowID != metadata.WorkflowID || metadata.DispatchKey == "" ||
		metadata.DefinitionID == "" || metadata.Version < 1 || metadata.Pointer.RetryCount == nil ||
		*metadata.Pointer.RetryCount < 0 {
		return mixedReply{}, fmt.Errorf("missing or inconsistent workflow activity context")
	}

	reply := mixedReply{DispatchKey: metadata.DispatchKey}
	var value *int64
	var failFirst *bool
	switch {
	case json.Unmarshal(fields["value"], &value) != nil || json.Unmarshal(fields["failFirst"], &failFirst) != nil || value == nil || failFirst == nil:
		message := "missing or invalid activity input"
		reply.Error = &message
	case *value > 1<<60 || *value < -(1<<60):
		message := "input out of range"
		reply.Error = &message
	case *failFirst && *metadata.Pointer.RetryCount == 0:
		message := "requested first-attempt failure"
		reply.Error = &message
	default:
		reply.Outputs = &mixedOutput{Doubled: *value * 2, Runtime: "go"}
		reply.Result = &completionResult{Proceed: true}
	}
	return reply, nil
}
