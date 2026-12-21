// Package model defines the inputs, registrations, and results used by the Go worker SDK.
package model

import (
	"context"
	"encoding/json"
	"time"
)

// Task is work leased by the Hub. Payload preserves the original application JSON.
type Task struct {
	ID          string          `json:"id"`
	HubID       string          `json:"hubId"`
	PartitionID int             `json:"partitionId"`
	TaskType    string          `json:"taskType"`
	WorkflowID  string          `json:"workflowId"`
	Version     int             `json:"version"`
	Epoch       int64           `json:"epoch"`
	LeaseUntil  time.Time       `json:"leaseUntil"`
	Payload     json.RawMessage `json:"payload"`
}

// ActivityHandler returns a JSON-serializable completion. For an external workflow
// activity, return the Hub reply envelope for business failures as well as successes.
// A Go error leaves the task uncompleted. Handlers should honor context cancellation.
type ActivityHandler func(context.Context, Task) (any, error)

// Activity binds an activity type and version to its handler in the worker's Hub.
type Activity struct {
	Type     string
	Version  int
	Contract any
	// WorkflowOnly marks an external workflow activity. The default accepts standalone tasks.
	WorkflowOnly bool
	Handle       ActivityHandler
	// VerifyCompletionReplay resends an acknowledged completion for interoperability diagnostics.
	VerifyCompletionReplay bool
}

// ProcessorTopology describes optional placement metadata verified by the Hub.
type ProcessorTopology struct {
	Region string            `json:"region,omitempty"`
	NodeID string            `json:"nodeId,omitempty"`
	Zone   string            `json:"zone,omitempty"`
	Labels map[string]string `json:"labels,omitempty"`
}
