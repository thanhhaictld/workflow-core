package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

const portableID = "go-portable-sequence"
const portableFormat = "go-sequence/v1"
const activityPointer = "increment"
const eventPointer = "release"

type sequenceState struct {
	Format    string       `json:"format"`
	Step      int          `json:"step"`
	WakeAt    time.Time    `json:"wakeAt"`
	EventAsOf time.Time    `json:"eventAsOf"`
	Data      sequenceData `json:"data"`
}

type sequenceData struct {
	Value   int64           `json:"value"`
	Runtime string          `json:"runtime,omitempty"`
	Release json.RawMessage `json:"release,omitempty"`
}

func portableWorkflow() model.Workflow {
	return model.Workflow{
		DefinitionID: portableID, Version: 1, StepCount: 3,
		Metadata: map[string]any{
			"executionMode": "native", "runtimeKind": portableFormat, "protocolVersion": 1,
			"steps": []any{
				map[string]any{"stepId": 0, "name": "Delay", "kind": "Timer"},
				map[string]any{"stepId": 1, "name": "Increment in .NET", "kind": "Activity", "activityType": "dotnet-increment"},
				map[string]any{"stepId": 2, "name": "Wait for release", "kind": "Event"},
			},
		},
		Decide: func(_ context.Context, runtime model.WorkflowRuntime) (model.WorkflowDecision, error) {
			return decideSequence(runtime, time.Now().UTC())
		},
	}
}

func decideSequence(r model.WorkflowRuntime, now time.Time) (model.WorkflowDecision, error) {
	state := sequenceState{Format: portableFormat}
	decision := model.WorkflowDecision{Status: "Runnable", ActiveDispatches: []string{}}
	history := func(pointer string, step int, event string) {
		decision.History = append(decision.History, model.WorkflowHistory{
			PointerID: pointer, StepID: step, EventType: event, Scope: []string{}, Attempt: 1,
		})
	}
	var input map[string]json.RawMessage
	if len(r.Snapshot) == 0 || string(r.Snapshot) == "null" {
		var value *int64
		var wait *int
		if json.Unmarshal(r.Input, &input) != nil || json.Unmarshal(input["value"], &value) != nil || value == nil ||
			json.Unmarshal(input["waitSeconds"], &wait) != nil || wait == nil || *wait < 1 || *wait > 300 || *value >= 1<<60 || *value < -(1<<60) {
			decision.Snapshot = state
			decision.Status = "Terminated"
			history("delay", 0, "StepFailed")
			return decision, nil
		}
		state.Data.Value = *value
		state.WakeAt = now.Add(time.Duration(*wait) * time.Second)
	} else if err := json.Unmarshal(r.Snapshot, &state); err != nil || state.Format != portableFormat {
		return model.WorkflowDecision{}, fmt.Errorf("incompatible sequence snapshot")
	}
	dispatchKey := activityPointer + ":1"
	switch state.Step {
	case 0:
		if now.Before(state.WakeAt) {
			decision.WakeAt = &state.WakeAt
			decision.Timer = &model.WorkflowTimer{PointerID: "delay", StepID: 0}
			break
		}
		history("delay", 0, "StepCompleted")
		state.Step = 1
		decision.Activities = []model.WorkflowDispatch{{
			DispatchKey: dispatchKey, PointerID: activityPointer, StepID: 1, ActivityType: "dotnet-increment", Version: 1,
			Input: map[string]any{"value": state.Data.Value, "__hubContext": map[string]any{
				"dispatchKey": dispatchKey, "workflowId": r.ID, "definitionId": portableID, "version": 1,
				"pointer": map[string]any{"id": activityPointer, "stepId": 1, "retryCount": 0, "persistenceKind": "json", "eventKind": "json"},
			}},
		}}
		decision.ActiveDispatches = []string{dispatchKey}
	case 1:
		decision.ActiveDispatches = []string{dispatchKey}
		for _, msg := range r.Inbox {
			if msg.Kind != "Activity" || msg.PointerID != activityPointer {
				continue
			}
			var reply struct {
				DispatchKey string
				Outputs     map[string]json.RawMessage
				Result      *completionResult
				Error       *string
			}
			if err := json.Unmarshal(msg.Payload, &reply); err != nil || reply.DispatchKey != dispatchKey {
				return model.WorkflowDecision{}, fmt.Errorf("invalid sequence activity reply")
			}
			decision.ConsumedInbox = []int64{msg.ID}
			decision.ActiveDispatches = []string{}
			var value *int64
			var runtimeName string
			if reply.Error != nil || reply.Result == nil || !reply.Result.Proceed ||
				json.Unmarshal(reply.Outputs["value"], &value) != nil || value == nil ||
				json.Unmarshal(reply.Outputs["runtime"], &runtimeName) != nil || runtimeName != "dotnet" {
				decision.Status = "Terminated"
				history(activityPointer, 1, "StepFailed")
				break
			}
			state.Data = sequenceData{Value: *value, Runtime: runtimeName}
			state.Step = 2
			state.EventAsOf = now
			history(activityPointer, 1, "StepCompleted")
			break
		}
	case 2:
		for _, msg := range r.Inbox {
			if msg.Kind != "Event" || msg.PointerID != eventPointer {
				continue
			}
			state.Data.Release = msg.Payload
			state.Step = 3
			decision.ConsumedInbox = []int64{msg.ID}
			decision.Status = "Complete"
			history(eventPointer, 2, "StepCompleted")
			break
		}
	default:
		return model.WorkflowDecision{}, fmt.Errorf("unsupported sequence step %d", state.Step)
	}
	if state.Step == 2 {
		decision.Subscriptions = []model.WorkflowSubscription{{
			PointerID: eventPointer, EventName: "release", EventKey: r.ID, AsOf: state.EventAsOf,
		}}
	}
	decision.Snapshot = state
	return decision, nil
}
