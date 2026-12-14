package main

import (
	"encoding/json"
	"fmt"

	"workflowcore.example/go-worker/wire"
)

const mixedActivity = "workflow-double"

var mixedRegistration = map[string]any{
	"hubId": namespace, "activityType": mixedActivity, "version": 1, "partitions": 4,
	"contract": map[string]any{
		"portableContractVersion": 1,
		"inputs": []map[string]string{
			{"name": "value", "type": "integer"},
			{"name": "failFirst", "type": "boolean"},
		},
		"outputs": []map[string]string{
			{"name": "doubled", "type": "integer"},
			{"name": "runtime", "type": "string"},
		},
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

func handleMixed(t task) (mixedReply, error) {
	var input struct {
		Value     *int64 `json:"value"`
		FailFirst *bool  `json:"failFirst"`
		Context   struct {
			DispatchKey  string `json:"dispatchKey"`
			WorkflowID   string `json:"workflowId"`
			DefinitionID string `json:"definitionId"`
			Version      int    `json:"version"`
			Pointer      struct {
				RetryCount *int `json:"retryCount"`
			} `json:"pointer"`
		} `json:"__hubContext"`
	}
	if err := json.Unmarshal(t.Payload, &input); err != nil {
		return mixedReply{}, err
	}
	metadata := input.Context
	if t.WorkflowID == "" || t.WorkflowID != metadata.WorkflowID || metadata.DispatchKey == "" ||
		metadata.DefinitionID == "" || metadata.Version < 1 || metadata.Pointer.RetryCount == nil ||
		*metadata.Pointer.RetryCount < 0 {
		return mixedReply{}, fmt.Errorf("missing or inconsistent workflow activity context")
	}

	reply := mixedReply{DispatchKey: metadata.DispatchKey}
	switch {
	case input.Value == nil || input.FailFirst == nil:
		message := "missing activity input"
		reply.Error = &message
	case *input.Value > 1<<60 || *input.Value < -(1<<60):
		message := "input out of range"
		reply.Error = &message
	case *input.FailFirst && *metadata.Pointer.RetryCount == 0:
		message := "requested first-attempt failure"
		reply.Error = &message
	default:
		reply.Outputs = &mixedOutput{Doubled: *input.Value * 2, Runtime: "go"}
		reply.Result = &completionResult{Proceed: true}
	}
	return reply, nil
}

func replayCompletion(execution wire.WorkerTransport_ExecutionClient, request *wire.Frame) error {
	replay := &wire.Frame{
		Kind: request.Kind, Correlation: uuid(), ResourceId: request.ResourceId, Payload: request.Payload,
	}
	if err := execution.Send(replay); err != nil {
		return err
	}
	reply, err := execution.Recv()
	if err != nil {
		return err
	}
	if reply.Kind != "reply" || reply.Correlation != replay.Correlation || reply.Status < 200 || reply.Status >= 300 {
		return fmt.Errorf("invalid replay acknowledgement: %d", reply.Status)
	}
	return nil
}
