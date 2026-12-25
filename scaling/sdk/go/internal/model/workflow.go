package model

import (
	"context"
	"encoding/json"
	"time"
)

// Workflow binds a native Hub definition version to a Go decision function.
type Workflow struct {
	DefinitionID string
	Version      int
	StepCount    int
	Metadata     any // A JSON object containing the Hub's native definition metadata.
	Decide       WorkflowHandler
}

// WorkflowHandler computes a decision from durable state. It should honor cancellation.
type WorkflowHandler func(context.Context, WorkflowRuntime) (WorkflowDecision, error)

// WorkflowRuntime is the Hub's current snapshot and inbox for a native workflow.
type WorkflowRuntime struct {
	ProtocolVersion int               `json:"protocolVersion"`
	ID              string            `json:"id"`
	HubID           string            `json:"hubId"`
	DefinitionID    string            `json:"definitionId"`
	Status          string            `json:"status"`
	Version         int               `json:"version"`
	Revision        int64             `json:"revision"`
	Input           json.RawMessage   `json:"input"`
	Snapshot        json.RawMessage   `json:"snapshot"`
	Inbox           []WorkflowMessage `json:"inbox"`
}

// WorkflowMessage is a durable inbox entry.
type WorkflowMessage struct {
	ID        int64           `json:"id"`
	PointerID string          `json:"pointerId"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
}

// WorkflowDecision contains the next snapshot and its atomic effects.
// Snapshot must encode as a JSON object. Status is Runnable, Suspended, Complete, or Terminated.
// The worker adds the lease fence and expected revision before sending it.
type WorkflowDecision struct {
	Snapshot      any                    `json:"snapshot"`
	Status        string                 `json:"status"`
	Runnable      bool                   `json:"runnable"`
	WakeAt        *time.Time             `json:"wakeAt,omitempty"`
	Timer         *WorkflowTimer         `json:"timer,omitempty"`
	ConsumedInbox []int64                `json:"consumedInbox"`
	Subscriptions []WorkflowSubscription `json:"subscriptions"`
	Activities    []WorkflowDispatch     `json:"activities"`
	History       []WorkflowHistory      `json:"history"`
	// ActiveDispatches is the full active set. An empty slice clears it. Nil leaves it unspecified.
	ActiveDispatches []string `json:"activeDispatches"`
}

type WorkflowTimer struct {
	PointerID string `json:"pointerId"`
	StepID    int    `json:"stepId"`
}

type WorkflowSubscription struct {
	PointerID string    `json:"pointerId"`
	EventName string    `json:"eventName"`
	EventKey  string    `json:"eventKey"`
	AsOf      time.Time `json:"asOf"`
}

type WorkflowDispatch struct {
	DispatchKey  string     `json:"dispatchKey"`
	PointerID    string     `json:"pointerId"`
	StepID       int        `json:"stepId"`
	ActivityType string     `json:"activityType"`
	Version      int        `json:"version"`
	Input        any        `json:"input"`
	NotBefore    *time.Time `json:"notBefore,omitempty"`
}

type WorkflowHistory struct {
	PointerID string   `json:"pointerId"`
	StepID    int      `json:"stepId"`
	EventType string   `json:"eventType"`
	Scope     []string `json:"scope"`
	Attempt   int      `json:"attempt"`
	Payload   any      `json:"payload,omitempty"`
}
