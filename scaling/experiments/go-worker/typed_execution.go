package main

import (
	"encoding/json"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"workflowcore.example/go-worker/portable"
	"workflowcore.example/go-worker/wire"
	"workflowcore.example/go-worker/wirev2"
)

type executionLane interface {
	Send(*wire.Frame) error
	Recv() (*wire.Frame, error)
}

type typedExecution struct {
	stream wirev2.WorkerTransport_ExecutionClient
}

func renewTypedLease(execution executionLane, task task, owner string) (int, error) {
	request := pack("heartbeat", map[string]any{"workerId": owner, "epoch": task.Epoch})
	request.Correlation, request.ResourceId = uuid(), task.ID
	if err := execution.Send(request); err != nil {
		return 0, err
	}
	reply, err := execution.Recv()
	if err != nil {
		return 0, err
	}
	if reply.Kind != "reply" || reply.Correlation != request.Correlation {
		return 0, fmt.Errorf("invalid typed heartbeat acknowledgement")
	}
	return int(reply.Status), nil
}

func (execution typedExecution) Send(frame *wire.Frame) error {
	request := &wirev2.ExecutionRequest{CorrelationId: frame.Correlation}
	switch frame.Kind {
	case "attach":
		var session identity
		if err := json.Unmarshal(frame.Payload, &session); err != nil {
			return err
		}
		request.Command = &wirev2.ExecutionRequest_Attach{Attach: &wirev2.Session{
			SessionId: session.SessionID, InstanceId: session.InstanceID, OwnerId: session.OwnerID,
		}}
	case "runtime":
		request.Command = &wirev2.ExecutionRequest_RuntimeRead{RuntimeRead: &wirev2.RuntimeRead{WorkflowId: frame.ResourceId}}
	case "heartbeat":
		var lease struct {
			WorkerID string `json:"workerId"`
			Epoch    int64  `json:"epoch"`
		}
		if err := json.Unmarshal(frame.Payload, &lease); err != nil {
			return err
		}
		request.Command = &wirev2.ExecutionRequest_Heartbeat{Heartbeat: &wirev2.Heartbeat{
			Lease: &wirev2.TaskLease{TaskId: frame.ResourceId, WorkerId: lease.WorkerID, Epoch: lease.Epoch},
		}}
	case "complete":
		completion, err := typedCompletion(frame)
		if err != nil {
			return err
		}
		request.Command = &wirev2.ExecutionRequest_Complete{Complete: completion}
	case "commit":
		commit, err := typedCommit(frame)
		if err != nil {
			return err
		}
		request.Command = &wirev2.ExecutionRequest_Commit{Commit: commit}
	default:
		return fmt.Errorf("unknown execution operation %q", frame.Kind)
	}
	return execution.stream.Send(request)
}

func (execution typedExecution) Recv() (*wire.Frame, error) {
	response, err := execution.stream.Recv()
	if err != nil {
		return nil, err
	}
	if session := response.GetReady(); session != nil {
		return pack("ready", projectSession(session)), nil
	}
	reply := &wire.Frame{Kind: "reply", Correlation: response.CorrelationId}
	switch response.Code {
	case wirev2.ResultCode_RESULT_CODE_OK:
		reply.Status = 200
		if runtime := response.GetRuntime(); runtime != nil {
			projected, err := projectRuntime(runtime)
			if err != nil {
				return nil, err
			}
			reply = pack("reply", projected)
			reply.Correlation, reply.Status = response.CorrelationId, 200
		}
	case wirev2.ResultCode_RESULT_CODE_STALE_LEASE, wirev2.ResultCode_RESULT_CODE_STALE_REVISION:
		reply.Status = 409
	case wirev2.ResultCode_RESULT_CODE_NOT_FOUND:
		reply.Status = 404
	case wirev2.ResultCode_RESULT_CODE_TEMPORARILY_UNAVAILABLE:
		reply.Status = 503
	default:
		reply.Status = 400
	}
	return reply, nil
}

func typedCompletion(frame *wire.Frame) (*wirev2.Completion, error) {
	var body struct {
		WorkerID string          `json:"workerId"`
		Epoch    int64           `json:"epoch"`
		Result   json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(frame.Payload, &body); err != nil {
		return nil, err
	}
	completion := &wirev2.Completion{Lease: &wirev2.TaskLease{TaskId: frame.ResourceId, WorkerId: body.WorkerID, Epoch: body.Epoch}}
	var activity struct {
		DispatchKey string          `json:"dispatchKey"`
		Outputs     json.RawMessage `json:"outputs"`
		Error       *string         `json:"error"`
	}
	if err := json.Unmarshal(body.Result, &activity); err != nil {
		return nil, err
	}
	if activity.DispatchKey == "" {
		completion.Result = &wirev2.Completion_StandaloneJson{StandaloneJson: body.Result}
	} else {
		reply := &wirev2.ActivityReply{DispatchKey: activity.DispatchKey}
		if activity.Error != nil {
			reply.Outcome = &wirev2.ActivityReply_Failure{Failure: &wirev2.ActivityFailure{Message: *activity.Error}}
		} else {
			reply.Outcome = &wirev2.ActivityReply_Success{Success: &wirev2.ActivitySuccess{OutputsJson: activity.Outputs}}
		}
		completion.Result = &wirev2.Completion_Activity{Activity: reply}
	}
	return completion, nil
}

func typedCommit(frame *wire.Frame) (*wirev2.Commit, error) {
	var commit struct {
		WorkerID         string            `json:"workerId"`
		Epoch            int64             `json:"epoch"`
		TaskID           string            `json:"taskId"`
		ExpectedRevision int64             `json:"expectedRevision"`
		Status           string            `json:"status"`
		Runnable         bool              `json:"runnable"`
		Snapshot         portable.Snapshot `json:"snapshot"`
		ConsumedInbox    []int64           `json:"consumedInbox"`
		ActiveDispatches []string          `json:"activeDispatches"`
		WakeAt           *time.Time        `json:"wakeAt"`
		Timer            *struct {
			PointerID string `json:"pointerId"`
			StepID    uint32 `json:"stepId"`
		} `json:"timer"`
		Subscriptions []struct {
			PointerID string    `json:"pointerId"`
			EventName string    `json:"eventName"`
			EventKey  string    `json:"eventKey"`
			AsOf      time.Time `json:"asOf"`
		} `json:"subscriptions"`
		Activities []struct {
			DispatchKey     string          `json:"dispatchKey"`
			PointerID       string          `json:"pointerId"`
			StepID          uint32          `json:"stepId"`
			ActivityType    string          `json:"activityType"`
			ActivityVersion uint32          `json:"version"`
			Input           json.RawMessage `json:"input"`
		} `json:"activities"`
		History []struct {
			EventType string   `json:"eventType"`
			PointerID string   `json:"pointerId"`
			StepID    uint32   `json:"stepId"`
			Scope     []string `json:"scope"`
			Attempt   uint32   `json:"attempt"`
		} `json:"history"`
	}
	if err := json.Unmarshal(frame.Payload, &commit); err != nil {
		return nil, err
	}
	data, err := json.Marshal(commit.Snapshot.Data)
	if err != nil {
		return nil, err
	}
	snapshot := &wirev2.PortableSnapshot{
		FormatVersion: uint32(commit.Snapshot.FormatVersion), StepIndex: uint32(commit.Snapshot.StepIndex),
		State: wireState(commit.Snapshot.Status), DataJson: data, Error: commit.Snapshot.Error,
	}
	if commit.Snapshot.WakeAt != nil {
		snapshot.WakeAt = timestamppb.New(*commit.Snapshot.WakeAt)
	}
	if snapshot.State == wirev2.WorkflowState_WORKFLOW_STATE_UNSPECIFIED {
		return nil, fmt.Errorf("invalid portable snapshot status")
	}
	typed := &wirev2.Commit{
		WorkflowId:       frame.ResourceId,
		Lease:            &wirev2.TaskLease{TaskId: commit.TaskID, WorkerId: commit.WorkerID, Epoch: commit.Epoch},
		ExpectedRevision: commit.ExpectedRevision, State: wireState(commit.Status), RunnableNow: commit.Runnable,
		Snapshot:      &wirev2.RuntimeSnapshot{Format: &wirev2.RuntimeSnapshot_Portable{Portable: snapshot}},
		ConsumedInbox: commit.ConsumedInbox, ActiveDispatches: commit.ActiveDispatches,
	}
	if commit.Timer != nil && commit.WakeAt != nil {
		typed.Timer = &wirev2.Timer{PointerId: commit.Timer.PointerID, StepIndex: commit.Timer.StepID, WakeAt: timestamppb.New(*commit.WakeAt)}
	}
	for _, subscription := range commit.Subscriptions {
		typed.Subscriptions = append(typed.Subscriptions, &wirev2.Subscription{
			PointerId: subscription.PointerID, Name: subscription.EventName, Key: subscription.EventKey,
			EffectiveAt: timestamppb.New(subscription.AsOf),
		})
	}
	for _, activity := range commit.Activities {
		typed.Activities = append(typed.Activities, &wirev2.ActivityDispatch{StepIndex: activity.StepID,
			Activity: &wirev2.ActivityTask{
				Identity:    &wirev2.Capability{ActivityType: activity.ActivityType, ActivityVersion: activity.ActivityVersion},
				DispatchKey: activity.DispatchKey, PointerId: activity.PointerID, InputJson: activity.Input,
			},
		})
	}
	for _, entry := range commit.History {
		typed.History = append(typed.History, &wirev2.HistoryEntry{
			EventType: entry.EventType, PointerId: entry.PointerID, StepIndex: entry.StepID,
			Scope: entry.Scope, Attempt: entry.Attempt,
		})
	}
	return typed, nil
}

func projectRuntime(runtime *wirev2.Runtime) (hubPortableRuntime, error) {
	if runtime.Definition == nil || !runtime.CreatedAt.IsValid() {
		return hubPortableRuntime{}, fmt.Errorf("incomplete typed runtime")
	}
	projected := hubPortableRuntime{
		ProtocolVersion: 1, ID: runtime.WorkflowId, HubID: runtime.Definition.HubId,
		DefinitionID: runtime.Definition.DefinitionId, Version: int(runtime.Definition.Version),
		Revision: runtime.Revision, Status: stateName(runtime.State), CreatedAt: runtime.CreatedAt.AsTime(),
	}
	if err := json.Unmarshal(runtime.InputJson, &projected.Input); err != nil {
		return hubPortableRuntime{}, err
	}
	if runtime.Snapshot != nil {
		snapshot := runtime.Snapshot.GetPortable()
		if snapshot == nil {
			return hubPortableRuntime{}, fmt.Errorf("received nonportable workflow state")
		}
		projected.Snapshot = &portable.Snapshot{
			FormatVersion: int(snapshot.FormatVersion), StepIndex: int(snapshot.StepIndex),
			Status: stateName(snapshot.State), Error: snapshot.Error,
		}
		if err := json.Unmarshal(snapshot.DataJson, &projected.Snapshot.Data); err != nil {
			return hubPortableRuntime{}, err
		}
		if snapshot.WakeAt != nil {
			deadline := snapshot.WakeAt.AsTime()
			projected.Snapshot.WakeAt = &deadline
		}
	}
	for _, entry := range runtime.Inbox {
		inbox := hubPortableInbox{ID: entry.Id, PointerID: entry.PointerId}
		switch payload := entry.Payload.(type) {
		case *wirev2.InboxEntry_Activity:
			inbox.Kind = "Activity"
			result := map[string]any{"dispatchKey": payload.Activity.DispatchKey}
			if failure := payload.Activity.GetFailure(); failure != nil {
				result["error"] = failure.Message
			} else if success := payload.Activity.GetSuccess(); success != nil {
				result["outputs"] = json.RawMessage(success.OutputsJson)
			} else {
				return hubPortableRuntime{}, fmt.Errorf("invalid typed activity inbox entry")
			}
			body, err := json.Marshal(result)
			if err != nil {
				return hubPortableRuntime{}, err
			}
			inbox.Payload = body
		case *wirev2.InboxEntry_EventJson:
			inbox.Kind, inbox.Payload = "Event", payload.EventJson
		default:
			return hubPortableRuntime{}, fmt.Errorf("invalid typed inbox entry")
		}
		projected.Inbox = append(projected.Inbox, inbox)
	}
	return projected, nil
}

func wireState(name string) wirev2.WorkflowState {
	switch name {
	case "Runnable":
		return wirev2.WorkflowState_WORKFLOW_STATE_RUNNABLE
	case "Waiting":
		return wirev2.WorkflowState_WORKFLOW_STATE_WAITING
	case "Complete":
		return wirev2.WorkflowState_WORKFLOW_STATE_COMPLETE
	case "Failed":
		return wirev2.WorkflowState_WORKFLOW_STATE_FAILED
	case "Terminated":
		return wirev2.WorkflowState_WORKFLOW_STATE_TERMINATED
	default:
		return wirev2.WorkflowState_WORKFLOW_STATE_UNSPECIFIED
	}
}

func stateName(state wirev2.WorkflowState) string {
	switch state {
	case wirev2.WorkflowState_WORKFLOW_STATE_RUNNABLE:
		return "Runnable"
	case wirev2.WorkflowState_WORKFLOW_STATE_WAITING:
		return "Waiting"
	case wirev2.WorkflowState_WORKFLOW_STATE_COMPLETE:
		return "Complete"
	case wirev2.WorkflowState_WORKFLOW_STATE_FAILED:
		return "Failed"
	case wirev2.WorkflowState_WORKFLOW_STATE_TERMINATED:
		return "Terminated"
	default:
		return ""
	}
}
