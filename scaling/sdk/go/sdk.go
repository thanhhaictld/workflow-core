package sdk

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/model"
	"github.com/thanhhaictld/workflow-core/scaling/sdk/go/internal/services"
)

// Config identifies a Hub worker endpoint and the namespace it serves.
type Config struct {
	Address             string
	Token               string
	TLSConfig           *tls.Config
	HubID               string
	PartitionCount      int
	WorkflowConcurrency int // Concurrent workflow decisions, 1..256. Zero selects eight.
	Topology            *ProcessorTopology
	TopologyKey         string
	Logger              *log.Logger
}

// Public registration and decision types used by handlers.
type Task = model.Task
type ActivityHandler = model.ActivityHandler
type Activity = model.Activity
type ProcessorTopology = model.ProcessorTopology
type Workflow = model.Workflow
type WorkflowHandler = model.WorkflowHandler
type WorkflowRuntime = model.WorkflowRuntime
type WorkflowMessage = model.WorkflowMessage
type WorkflowDecision = model.WorkflowDecision
type WorkflowTimer = model.WorkflowTimer
type WorkflowSubscription = model.WorkflowSubscription
type WorkflowDispatch = model.WorkflowDispatch
type WorkflowHistory = model.WorkflowHistory

// Worker collects versioned registrations and runs them against one Hub namespace.
type Worker struct {
	config       Config
	activities   []Activity
	workflows    []Workflow
	activityKeys map[string]struct{}
	workflowKeys map[string]struct{}
}

// New creates a worker. Call RegisterActivity or RegisterWorkflow before Run.
func New(config Config) (*Worker, error) {
	if config.Address == "" || config.Token == "" || config.TLSConfig == nil || config.HubID == "" || config.PartitionCount < 1 {
		return nil, fmt.Errorf("address, token, TLS, Hub ID, and a positive partition count are required")
	}
	if config.WorkflowConcurrency < 0 || config.WorkflowConcurrency > 256 {
		return nil, fmt.Errorf("workflow concurrency must be between 0 and 256")
	}
	return &Worker{config: config, activityKeys: map[string]struct{}{}, workflowKeys: map[string]struct{}{}}, nil
}

// RegisterActivity binds one activity type and version to a handler.
func (w *Worker) RegisterActivity(activity Activity) error {
	if activity.Type == "" || activity.Version < 1 || activity.Handle == nil {
		return fmt.Errorf("activity type, positive version, and handler are required")
	}
	key := fmt.Sprintf("%s:%d", activity.Type, activity.Version)
	if _, exists := w.activityKeys[key]; exists {
		return fmt.Errorf("activity %s is already registered", key)
	}
	w.activityKeys[key] = struct{}{}
	w.activities = append(w.activities, activity)
	return nil
}

// RegisterWorkflow binds one native workflow definition version to a decision handler.
func (w *Worker) RegisterWorkflow(workflow Workflow) error {
	if workflow.DefinitionID == "" || workflow.Version < 1 || workflow.Decide == nil {
		return fmt.Errorf("workflow definition ID, positive version, and decision handler are required")
	}
	key := fmt.Sprintf("%s:%d", workflow.DefinitionID, workflow.Version)
	if _, exists := w.workflowKeys[key]; exists {
		return fmt.Errorf("workflow %s is already registered", key)
	}
	w.workflowKeys[key] = struct{}{}
	w.workflows = append(w.workflows, workflow)
	return nil
}

// Run publishes registrations, processes leased work, and returns when ctx is canceled or the Hub rejects startup.
func (w *Worker) Run(ctx context.Context) error {
	inner, err := services.NewWorker(services.Config{
		Address: w.config.Address, Token: w.config.Token, TLSConfig: w.config.TLSConfig,
		HubID: w.config.HubID, PartitionCount: w.config.PartitionCount,
		WorkflowConcurrency: w.config.WorkflowConcurrency,
		Topology:            w.config.Topology, TopologyKey: w.config.TopologyKey, Logger: w.config.Logger,
	}, w.activities, w.workflows)
	if err != nil {
		return err
	}
	return inner.Run(ctx)
}
