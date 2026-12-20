package clients

import (
	"fmt"
	"strings"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

type TaskKind int

const (
	ActivityTask TaskKind = iota
	WorkflowTask
)

const NativeWorkflowTask = "__native_workflow__"

type TaskCapability struct {
	HubID    string `json:"hubId"`
	TaskType string `json:"taskType"`
	Version  int    `json:"version"`
}

type WorkflowCapability struct {
	HubID        string `json:"hubId"`
	DefinitionID string `json:"definitionId"`
	Version      int    `json:"version"`
}

type Lane struct {
	HubID     string               `json:"hubId"`
	Kind      TaskKind             `json:"kind"`
	Tasks     []TaskCapability     `json:"tasks"`
	Workflows []WorkflowCapability `json:"workflows,omitempty"`
}

type Registration struct {
	ProcessorID    string                   `json:"processorId"`
	PartitionCount int                      `json:"partitionCount"`
	ActivitySlots  int                      `json:"activitySlots"`
	WorkflowSlots  int                      `json:"workflowSlots"`
	Capabilities   []Lane                   `json:"capabilities"`
	Topology       *model.ProcessorTopology `json:"topology,omitempty"`
}

type Identity struct {
	SessionID  string `json:"sessionId"`
	InstanceID string `json:"instanceId"`
	OwnerID    string `json:"ownerId"`
}

type Route struct {
	HubID      string    `json:"hubId"`
	Partition  int       `json:"partition"`
	OwnerEpoch int64     `json:"ownerEpoch"`
	LeaseUntil time.Time `json:"leaseUntil"`
	Session    Identity  `json:"session"`
}

type Grant struct {
	Sequence   int64    `json:"sequence"`
	HubID      string   `json:"hubId"`
	Partition  int      `json:"partition"`
	OwnerEpoch int64    `json:"ownerEpoch"`
	Kind       TaskKind `json:"kind"`
	Credits    int      `json:"credits"`
}

type Recovery struct {
	Session Identity `json:"session"`
	Grant   Grant    `json:"grant"`
}

func (r Recovery) Owner() string {
	return fmt.Sprintf("push:%s:%d", strings.ReplaceAll(r.Session.SessionID, "-", ""), r.Grant.Sequence)
}

type Assignment struct {
	SessionID string       `json:"sessionId"`
	Grant     Grant        `json:"grant"`
	Tasks     []model.Task `json:"tasks"`
	Uncertain bool         `json:"uncertain"`
}
