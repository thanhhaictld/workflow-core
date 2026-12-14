package main

import (
	"encoding/json"
	"fmt"

	"workflowcore.example/go-worker/wire"
	"workflowcore.example/go-worker/wirev2"
)

type controlLane interface {
	Send(*wire.Frame) error
	Recv() (*wire.Frame, error)
}

type typedControl struct {
	stream wirev2.WorkerTransport_ControlClient
}

type processorRegistration struct {
	ProcessorID    string `json:"processorId"`
	PartitionCount uint32 `json:"partitionCount"`
	ActivitySlots  uint32 `json:"activitySlots"`
	WorkflowSlots  uint32 `json:"workflowSlots"`
	Capabilities   []struct {
		HubID string `json:"hubId"`
		Kind  int    `json:"kind"`
		Tasks []struct {
			TaskType string `json:"taskType"`
			Version  uint32 `json:"version"`
		} `json:"tasks"`
		Workflows []struct {
			DefinitionID string `json:"definitionId"`
			Version      uint32 `json:"version"`
		} `json:"workflows"`
	} `json:"capabilities"`
}

func (control typedControl) Send(frame *wire.Frame) error {
	switch frame.Kind {
	case "register-distributed":
		var registration processorRegistration
		if err := json.Unmarshal(frame.Payload, &registration); err != nil {
			return err
		}
		typed := &wirev2.Register{
			ProcessorId: registration.ProcessorID, PartitionCount: registration.PartitionCount,
			ActivitySlots: registration.ActivitySlots, WorkflowSlots: registration.WorkflowSlots,
		}
		for _, group := range registration.Capabilities {
			if group.Kind == 0 {
				for _, activity := range group.Tasks {
					typed.Activities = append(typed.Activities, &wirev2.Capability{
						HubId: group.HubID, ActivityType: activity.TaskType, ActivityVersion: activity.Version,
					})
				}
			}
			for _, workflow := range group.Workflows {
				typed.Workflows = append(typed.Workflows, &wirev2.Definition{
					HubId: group.HubID, DefinitionId: workflow.DefinitionID, Version: workflow.Version,
					PortableFormatVersion: 1,
				})
			}
		}
		return control.stream.Send(&wirev2.ControlRequest{Command: &wirev2.ControlRequest_Register{Register: typed}})
	case "distributed-grants":
		var grants []recovery
		if err := json.Unmarshal(frame.Payload, &grants); err != nil {
			return err
		}
		batch := &wirev2.GrantBatch{}
		for _, offer := range grants {
			grant := offer.Grant
			batch.Grants = append(batch.Grants, &wirev2.Grant{
				Sequence: grant.Sequence, HubId: grant.HubID, Partition: uint32(grant.Partition),
				OwnerEpoch: grant.OwnerEpoch, Lane: wirev2.Lane(grant.Kind + 1), Credits: uint32(grant.Credits),
				OwnerSession: &wirev2.Session{
					SessionId: offer.Session.SessionID, InstanceId: offer.Session.InstanceID, OwnerId: offer.Session.OwnerID,
				},
			})
		}
		return control.stream.Send(&wirev2.ControlRequest{Command: &wirev2.ControlRequest_GrantBatch{GrantBatch: batch}})
	default:
		return fmt.Errorf("unsupported control send %q", frame.Kind)
	}
}

func (control typedControl) Recv() (*wire.Frame, error) {
	reply, err := control.stream.Recv()
	if err != nil {
		return nil, err
	}
	switch typed := reply.Response.(type) {
	case *wirev2.ControlReply_Ready:
		return pack("ready", projectSession(typed.Ready)), nil
	case *wirev2.ControlReply_Pulse:
		return pack("pulse", nil), nil
	case *wirev2.ControlReply_Topology:
		var routes []route
		for _, entry := range typed.Topology.Routes {
			if entry.OwnerSession == nil || !entry.LeaseUntil.IsValid() {
				return nil, fmt.Errorf("invalid typed route")
			}
			routes = append(routes, route{
				HubID: entry.HubId, Partition: int(entry.Partition), OwnerEpoch: entry.OwnerEpoch,
				LeaseUntil: entry.LeaseUntil.AsTime(), Session: projectSession(entry.OwnerSession),
			})
		}
		return pack("topology", routes), nil
	case *wirev2.ControlReply_Assignment:
		projected, err := projectAssignment(typed.Assignment)
		if err != nil {
			return nil, err
		}
		return pack("assignment", projected), nil
	default:
		return nil, fmt.Errorf("unknown typed control reply")
	}
}

func projectSession(session *wirev2.Session) identity {
	return identity{SessionID: session.GetSessionId(), InstanceID: session.GetInstanceId(), OwnerID: session.GetOwnerId()}
}

func projectAssignment(message *wirev2.Assignment) (assignment, error) {
	offer := message.Grant
	if offer == nil || (offer.Lane != wirev2.Lane_LANE_ACTIVITY && offer.Lane != wirev2.Lane_LANE_WORKFLOW) {
		return assignment{}, fmt.Errorf("missing typed assignment grant")
	}
	projected := assignment{
		SessionID: message.SessionId, Uncertain: message.Uncertain,
		Grant: grant{Sequence: offer.Sequence, HubID: offer.HubId, Partition: int(offer.Partition),
			OwnerEpoch: offer.OwnerEpoch, Kind: int(offer.Lane) - 1, Credits: int(offer.Credits)},
	}
	owner := (recovery{Session: identity{SessionID: projected.SessionID}, Grant: projected.Grant}).owner()
	for _, leased := range message.Tasks {
		if leased.Lease == nil || leased.Lease.WorkerId != owner || !leased.LeaseUntil.IsValid() {
			return assignment{}, fmt.Errorf("invalid typed task lease")
		}
		task := task{
			ID: leased.Lease.TaskId, HubID: leased.HubId, PartitionID: int(leased.PartitionId),
			WorkflowID: leased.WorkflowId, Epoch: leased.Lease.Epoch, LeaseUntil: leased.LeaseUntil.AsTime(),
		}
		switch kind := leased.Kind.(type) {
		case *wirev2.Task_Workflow:
			task.TaskType, task.Version = nativeWorkflow, int(kind.Workflow.TaskVersion)
		case *wirev2.Task_Activity:
			capability := kind.Activity.Identity
			if capability == nil || capability.HubId != task.HubID || !json.Valid(kind.Activity.InputJson) {
				return assignment{}, fmt.Errorf("invalid typed activity task")
			}
			task.TaskType, task.Version = capability.ActivityType, int(capability.ActivityVersion)
			task.Payload = kind.Activity.InputJson
		default:
			return assignment{}, fmt.Errorf("unknown typed task kind")
		}
		projected.Tasks = append(projected.Tasks, task)
	}
	return projected, nil
}
