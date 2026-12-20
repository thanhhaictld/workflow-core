package services

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf16"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/internal/clients"
	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

type registrationKey struct {
	name    string
	version int
}

type publication struct {
	path string
	name string
	body json.RawMessage
}

type registry struct {
	activities   map[registrationKey]model.Activity
	workflows    map[registrationKey]model.WorkflowHandler
	registration clients.Registration
	publications []publication
}

func newRegistry(hubID string, partitions int, activities []model.Activity, workflows []model.Workflow) (registry, error) {
	if len(activities)+len(workflows) == 0 {
		return registry{}, fmt.Errorf("register at least one activity or workflow")
	}
	if len(activities) > 128 || len(workflows) > 128 {
		return registry{}, fmt.Errorf("the Hub accepts at most 128 registrations per lane")
	}
	r := registry{
		activities:   make(map[registrationKey]model.Activity, len(activities)),
		workflows:    make(map[registrationKey]model.WorkflowHandler, len(workflows)),
		registration: clients.Registration{PartitionCount: partitions},
	}
	activityLane := clients.Lane{HubID: hubID, Kind: clients.ActivityTask}
	for _, activity := range activities {
		key := registrationKey{activity.Type, activity.Version}
		if !validHubName(activity.Type) || activity.Version < 1 ||
			activity.Handle == nil || activity.Type == clients.NativeWorkflowTask || activity.Type == "__workflow__" ||
			r.activities[key].Handle != nil {
			return registry{}, fmt.Errorf("invalid or duplicate activity %q version %d", activity.Type, activity.Version)
		}
		body := map[string]any{"hubId": hubID, "activityType": activity.Type, "version": activity.Version, "partitions": partitions}
		if activity.Contract != nil {
			body["contract"] = activity.Contract
		}
		if err := r.addPublication("/api/hub/activity-registrations", activity.Type, body); err != nil {
			return registry{}, err
		}
		r.activities[key] = activity
		activityLane.Tasks = append(activityLane.Tasks, clients.TaskCapability{HubID: hubID, TaskType: activity.Type, Version: activity.Version})
	}
	if len(activityLane.Tasks) > 0 {
		r.registration.ActivitySlots = 1
		r.registration.Capabilities = append(r.registration.Capabilities, activityLane)
	}

	workflowLane := clients.Lane{
		HubID: hubID, Kind: clients.WorkflowTask,
		Tasks: []clients.TaskCapability{{HubID: hubID, TaskType: clients.NativeWorkflowTask, Version: 1}},
	}
	for _, workflow := range workflows {
		key := registrationKey{workflow.DefinitionID, workflow.Version}
		if !validHubName(workflow.DefinitionID) || workflow.Version < 1 ||
			workflow.StepCount < 1 || workflow.StepCount > 128 || workflow.Decide == nil || r.workflows[key] != nil {
			return registry{}, fmt.Errorf("invalid or duplicate workflow %q version %d", workflow.DefinitionID, workflow.Version)
		}
		body := map[string]any{
			"hubId": hubID, "definitionId": workflow.DefinitionID, "version": workflow.Version,
			"partitions": partitions, "stepCount": workflow.StepCount, "metadata": workflow.Metadata,
		}
		if err := r.addPublication("/api/hub/definitions", workflow.DefinitionID, body); err != nil {
			return registry{}, err
		}
		r.workflows[key] = workflow.Decide
		workflowLane.Workflows = append(workflowLane.Workflows, clients.WorkflowCapability{
			HubID: hubID, DefinitionID: workflow.DefinitionID, Version: workflow.Version,
		})
	}
	if len(workflowLane.Workflows) > 0 {
		r.registration.WorkflowSlots = 1
		r.registration.Capabilities = append(r.registration.Capabilities, workflowLane)
	}
	return r, nil
}

func validHubName(name string) bool {
	// The Hub's .NET string length counts UTF-16 code units.
	return strings.TrimSpace(name) != "" && len(utf16.Encode([]rune(name))) <= 80
}

func (r *registry) addPublication(path, name string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode registration %q: %w", name, err)
	}
	r.publications = append(r.publications, publication{path: path, name: name, body: payload})
	return nil
}

func (w *Worker) activityFor(t model.Task) (model.Activity, error) {
	activity := w.registry.activities[registrationKey{t.TaskType, t.Version}]
	if t.HubID != w.hubID || activity.Handle == nil || activity.WorkflowOnly != (t.WorkflowID != "") {
		return model.Activity{}, fmt.Errorf("unexpected activity or workflow context for %s/%s version %d", t.HubID, t.TaskType, t.Version)
	}
	return activity, nil
}
