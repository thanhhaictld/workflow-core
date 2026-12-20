package services

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

const protocolVersion = 1

type workflowCommit struct {
	ProtocolVersion  int    `json:"protocolVersion"`
	TaskID           string `json:"taskId"`
	WorkerID         string `json:"workerId"`
	Epoch            int64  `json:"epoch"`
	ExpectedRevision int64  `json:"expectedRevision"`
	model.WorkflowDecision
}

func (w *Worker) workflowCommit(ctx context.Context, t model.Task, owner string, send operation) (workflowCommit, error) {
	if t.TaskType != clients.NativeWorkflowTask || t.WorkflowID == "" {
		return workflowCommit{}, fmt.Errorf("invalid workflow task")
	}
	runtime, err := w.readWorkflowRuntime(ctx, t.WorkflowID, send)
	if err != nil {
		return workflowCommit{}, err
	}
	decide := w.registry.workflows[registrationKey{runtime.DefinitionID, runtime.Version}]
	if runtime.ID != t.WorkflowID || runtime.HubID != w.hubID || decide == nil ||
		runtime.ProtocolVersion != protocolVersion || runtime.Status != "Runnable" {
		return workflowCommit{}, fmt.Errorf("incompatible workflow runtime")
	}
	if err := ctx.Err(); err != nil {
		return workflowCommit{}, err
	}
	decision, err := decide(ctx, runtime)
	if err != nil {
		return workflowCommit{}, err
	}
	// The Hub requires these collections and accepts empty arrays.
	if decision.ConsumedInbox == nil {
		decision.ConsumedInbox = []int64{}
	}
	if decision.Subscriptions == nil {
		decision.Subscriptions = []model.WorkflowSubscription{}
	}
	if decision.Activities == nil {
		decision.Activities = []model.WorkflowDispatch{}
	}
	if decision.History == nil {
		decision.History = []model.WorkflowHistory{}
	}
	return workflowCommit{
		ProtocolVersion: protocolVersion, TaskID: t.ID, WorkerID: owner, Epoch: t.Epoch,
		ExpectedRevision: runtime.Revision, WorkflowDecision: decision,
	}, nil
}

func (w *Worker) readWorkflowRuntime(ctx context.Context, id string, send operation) (model.WorkflowRuntime, error) {
	var runtime model.WorkflowRuntime
	reply, err := send("runtime", id, nil)
	if err == nil && reply.Status == http.StatusOK {
		err = json.Unmarshal(reply.Payload, &runtime)
		return runtime, err
	}
	code, err := w.rest.Request(ctx, http.MethodGet, "/api/hub/workflows/"+id+"/native-runtime", nil, &runtime)
	if err != nil || code != http.StatusOK {
		return model.WorkflowRuntime{}, fmt.Errorf("workflow runtime read: %d %v", code, err)
	}
	return runtime, nil
}
