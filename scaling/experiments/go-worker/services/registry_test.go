package services

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

func TestActivityRegistrationMatchesDispatch(t *testing.T) {
	handler := func(_ context.Context, task model.Task) (any, error) { return task.Payload, nil }
	activities := []model.Activity{
		{Type: "echo", Version: 1, Handle: handler},
		{Type: "echo", Version: 2, Handle: handler, WorkflowOnly: true},
	}
	r, err := newRegistry("test-hub", 8, activities, nil)
	if err != nil || len(r.publications) != 2 || r.registration.ActivitySlots != 1 || r.registration.WorkflowSlots != 0 {
		t.Fatalf("registration %+v: %v", r, err)
	}
	for i, cap := range r.registration.Capabilities[0].Tasks {
		var published struct {
			HubID        string
			ActivityType string
			Version      int
			Partitions   int
		}
		if err := json.Unmarshal(r.publications[i].body, &published); err != nil {
			t.Fatal(err)
		}
		if published.HubID != cap.HubID || published.ActivityType != cap.TaskType ||
			published.Version != cap.Version || published.Partitions != 8 {
			t.Fatalf("publication %+v does not match capability %+v", published, cap)
		}
	}
	if _, err := newRegistry("test-hub", 8, append(activities, activities[0]), nil); err == nil {
		t.Fatal("accepted duplicate activity")
	}
	w := Worker{hubID: "test-hub", registry: r}
	valid := model.Task{HubID: "test-hub", TaskType: "echo", Version: 1}
	if _, err := w.activityFor(valid); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*model.Task){
		func(t *model.Task) { t.HubID = "other" },
		func(t *model.Task) { t.Version = 2 },
		func(t *model.Task) { t.WorkflowID = "workflow" },
		func(t *model.Task) { t.TaskType = "unknown" },
	} {
		invalid := valid
		change(&invalid)
		if _, err := w.activityFor(invalid); err == nil {
			t.Fatalf("accepted %+v", invalid)
		}
	}
	valid.Version, valid.WorkflowID = 2, "workflow"
	if _, err := w.activityFor(valid); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowRegistrationAndCommitFence(t *testing.T) {
	executed := 0
	workflows := []model.Workflow{{
		DefinitionID: "counter", Version: 7, StepCount: 1,
		Decide: func(_ context.Context, runtime model.WorkflowRuntime) (model.WorkflowDecision, error) {
			executed++
			return model.WorkflowDecision{Status: "Complete", Snapshot: runtime.Input}, nil
		},
	}}
	r, err := newRegistry("test-hub", 8, nil, workflows)
	if err != nil {
		t.Fatal(err)
	}
	lane := r.registration.Capabilities[0]
	if r.registration.ActivitySlots != 0 || r.registration.WorkflowSlots != 1 || lane.Kind != clients.WorkflowTask ||
		lane.Workflows[0] != (clients.WorkflowCapability{HubID: "test-hub", DefinitionID: "counter", Version: 7}) {
		t.Fatalf("invalid workflow-only registration: %+v", r.registration)
	}
	w := Worker{hubID: "test-hub", registry: r}
	task := model.Task{ID: "task", TaskType: clients.NativeWorkflowTask, WorkflowID: "instance", Epoch: 2}
	runtime := model.WorkflowRuntime{
		ProtocolVersion: 1, ID: "instance", HubID: "test-hub", DefinitionID: "counter",
		Version: 7, Status: "Runnable", Revision: 9, Input: json.RawMessage(`{"count":42}`),
	}
	send := func(kind, id string, body any) (clients.Reply, error) {
		if kind != "runtime" || id != "instance" || body != nil {
			t.Fatalf("unexpected call %s %s %+v", kind, id, body)
		}
		payload, err := json.Marshal(runtime)
		return clients.Reply{Status: 200, Payload: payload}, err
	}
	commit, err := w.workflowCommit(context.Background(), task, "owner", send)
	if err != nil || commit.TaskID != "task" || commit.Epoch != 2 || commit.WorkerID != "owner" ||
		commit.ExpectedRevision != 9 || commit.ProtocolVersion != 1 || commit.Status != "Complete" ||
		commit.ConsumedInbox == nil || commit.Subscriptions == nil || commit.Activities == nil || commit.History == nil {
		t.Fatalf("invalid commit %+v: %v", commit, err)
	}
	runtime.Version--
	if _, err := w.workflowCommit(context.Background(), task, "owner", send); err == nil || executed != 1 {
		t.Fatalf("unregistered workflow invoked: calls=%d, err=%v", executed, err)
	}
}
