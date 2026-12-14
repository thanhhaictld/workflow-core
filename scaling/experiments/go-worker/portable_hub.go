package main

import (
	"encoding/json"
	"fmt"
	"time"

	"workflowcore.example/go-worker/portable"
	"workflowcore.example/go-worker/wire"
)

const nativeWorkflow = "__native_workflow__"

var portableExample = portable.Definition{
	FormatVersion: portable.FormatVersion,
	ID:            "portable-double",
	Version:       1,
	Steps: []portable.Step{
		{Kind: "activity", Activity: mixedActivity, ActivityVersion: 1,
			Inputs:  map[string]string{"value": "seed", "failFirst": "failFirst"},
			Outputs: map[string]string{"doubled": "doubled", "runtime": "runtime"}},
		{Kind: "timer", DelayMillis: 250},
		{Kind: "event", EventName: "portable-approve", EventKey: "double", Destination: "approved"},
	},
}

func portableRegistration() map[string]any {
	steps := make([]map[string]any, 0, len(portableExample.Steps))
	for index, step := range portableExample.Steps {
		steps = append(steps, map[string]any{"stepId": index, "kind": step.Kind, "activityType": step.Activity})
	}
	return map[string]any{
		"hubId": namespace, "definitionId": portableExample.ID, "version": portableExample.Version,
		"partitions": 4, "stepCount": len(steps),
		"metadata": map[string]any{
			"executionMode": "native", "portableFormatVersion": portableExample.FormatVersion,
			"definition": portableExample, "steps": steps,
		},
	}
}

type hubPortableRuntime struct {
	ProtocolVersion int                `json:"protocolVersion"`
	ID              string             `json:"id"`
	HubID           string             `json:"hubId"`
	DefinitionID    string             `json:"definitionId"`
	Version         int                `json:"version"`
	Revision        int64              `json:"revision"`
	Status          string             `json:"status"`
	CreatedAt       time.Time          `json:"createdAt"`
	Snapshot        *portable.Snapshot `json:"snapshot"`
	Input           portable.Data      `json:"input"`
	Inbox           []hubPortableInbox `json:"inbox"`
}

type hubPortableInbox struct {
	ID        int64           `json:"id"`
	PointerID string          `json:"pointerId"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
}

func portableCommit(execution executionLane, task task, owner string) (map[string]any, error) {
	request := &wire.Frame{Kind: "runtime", Correlation: uuid(), ResourceId: task.WorkflowID}
	if err := execution.Send(request); err != nil {
		return nil, err
	}
	response, err := execution.Recv()
	if err != nil {
		return nil, err
	}
	if response.Kind != "reply" || response.Correlation != request.Correlation || response.Status != 200 {
		return nil, fmt.Errorf("invalid portable runtime response: %d", response.Status)
	}
	var runtime hubPortableRuntime
	if err := json.Unmarshal(response.Payload, &runtime); err != nil {
		return nil, fmt.Errorf("decode portable runtime: %w", err)
	}
	return makePortableCommit(task, owner, runtime, time.Now().Truncate(100*time.Nanosecond))
}

func makePortableCommit(lease task, owner string, runtime hubPortableRuntime, decisionAt time.Time) (map[string]any, error) {
	if runtime.ProtocolVersion != 1 || runtime.ID == "" || runtime.ID != lease.WorkflowID ||
		runtime.HubID != lease.HubID || runtime.DefinitionID != portableExample.ID ||
		runtime.Version != portableExample.Version || runtime.Revision < 0 || runtime.Status != "Runnable" {
		return nil, fmt.Errorf("leased workflow is not a supported portable definition")
	}
	input := portable.Runtime{WorkflowID: runtime.ID, Snapshot: runtime.Snapshot, Input: runtime.Input, DecisionAt: decisionAt}
	inboxIDs := make([]int64, 0, len(runtime.Inbox))
	for _, entry := range runtime.Inbox {
		message := portable.Message{ID: entry.ID, PointerID: entry.PointerID}
		switch entry.Kind {
		case "Activity":
			var reply struct {
				DispatchKey string        `json:"dispatchKey"`
				Outputs     portable.Data `json:"outputs"`
				Error       string        `json:"error"`
			}
			if err := json.Unmarshal(entry.Payload, &reply); err != nil {
				return nil, fmt.Errorf("decode activity inbox entry: %w", err)
			}
			message.Kind, message.DispatchKey, message.Result, message.Error = "activity", reply.DispatchKey, reply.Outputs, reply.Error
		case "Event":
			message.Kind, message.EventData = "event", entry.Payload
		default:
			return nil, fmt.Errorf("unsupported portable inbox kind %q", entry.Kind)
		}
		input.Inbox = append(input.Inbox, message)
		inboxIDs = append(inboxIDs, entry.ID)
	}

	decision, err := portable.Decide(portableExample, input)
	if err != nil {
		return nil, err
	}
	snapshot := decision.Snapshot
	status := "Runnable"
	switch snapshot.Status {
	case "Failed":
		status = "Terminated"
	case "Complete":
		status = "Complete"
	}
	// Hub inbox entries target previously registered pointers. Extra messages
	// for an old wait are stale and cannot keep the workflow task runnable.
	commit := map[string]any{
		"protocolVersion": 1, "workerId": owner, "epoch": lease.Epoch,
		"expectedRevision": runtime.Revision, "taskId": lease.ID, "snapshot": snapshot,
		"status": status, "runnable": snapshot.Status == "Runnable",
		"consumedInbox": inboxIDs, "subscriptions": []any{}, "activities": []any{},
		"history": []any{}, "activeDispatches": []string{},
	}
	pointer := fmt.Sprintf("%s:%d", runtime.ID, snapshot.StepIndex)
	if snapshot.Status == "Waiting" {
		switch portableExample.Steps[snapshot.StepIndex].Kind {
		case "activity":
			commit["activeDispatches"] = []string{pointer + ":1"}
		case "timer":
			commit["wakeAt"] = snapshot.WakeAt
			commit["timer"] = map[string]any{"pointerId": pointer, "stepId": snapshot.StepIndex}
		case "event":
			step := portableExample.Steps[snapshot.StepIndex]
			commit["subscriptions"] = []any{map[string]any{
				"pointerId": pointer, "eventName": step.EventName, "eventKey": step.EventKey,
				"asOf": runtime.CreatedAt,
			}}
		}
	}
	if activity := decision.Activity; activity != nil {
		context, err := json.Marshal(map[string]any{
			"dispatchKey": activity.DispatchKey, "workflowId": runtime.ID,
			"definitionId": runtime.DefinitionID, "version": runtime.Version,
			"pointer": map[string]any{"id": activity.PointerID, "stepId": snapshot.StepIndex, "retryCount": 0},
		})
		if err != nil {
			return nil, err
		}
		activity.Input["__hubContext"] = context
		commit["activities"] = []any{map[string]any{
			"dispatchKey": activity.DispatchKey, "pointerId": activity.PointerID,
			"stepId": snapshot.StepIndex, "activityType": activity.Name, "version": activity.Version,
			"input": activity.Input,
		}}
	}
	if runtime.Snapshot == nil {
		commit["history"] = []any{portableHistory("WorkflowInitialized", pointer, 0)}
	} else if snapshot.StepIndex > runtime.Snapshot.StepIndex {
		step := runtime.Snapshot.StepIndex
		previousPointer := fmt.Sprintf("%s:%d", runtime.ID, step)
		commit["history"] = []any{portableHistory("StepCompleted", previousPointer, step)}
	}
	return commit, nil
}

func portableHistory(event, pointer string, index int) map[string]any {
	return map[string]any{"eventType": event, "pointerId": pointer, "stepId": index, "scope": []string{}, "attempt": 0}
}
