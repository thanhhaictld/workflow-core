package portable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const FormatVersion = 1

type Data map[string]json.RawMessage

type Definition struct {
	FormatVersion int    `json:"formatVersion"`
	ID            string `json:"definitionId"`
	Version       int    `json:"version"`
	Steps         []Step `json:"steps"`
}

type Step struct {
	Kind            string            `json:"kind"`
	Activity        string            `json:"activity,omitempty"`
	ActivityVersion int               `json:"activityVersion,omitempty"`
	Inputs          map[string]string `json:"inputs,omitempty"`
	Outputs         map[string]string `json:"outputs,omitempty"`
	DelayMillis     int64             `json:"delayMillis,omitempty"`
	EventName       string            `json:"eventName,omitempty"`
	EventKey        string            `json:"eventKey,omitempty"`
	Destination     string            `json:"destination,omitempty"`
	Branch          *Branch           `json:"branch,omitempty"`
}

type Branch struct {
	Key     string `json:"key"`
	IfTrue  int    `json:"ifTrue"`
	IfFalse int    `json:"ifFalse"`
}

func (definition Definition) Validate() error {
	if definition.FormatVersion != FormatVersion || !strings.HasPrefix(definition.ID, "portable-") ||
		len(definition.ID) == len("portable-") || definition.Version < 1 ||
		len(definition.Steps) == 0 || len(definition.Steps) > 128 {
		return fmt.Errorf("invalid portable definition identity or version")
	}
	for index, step := range definition.Steps {
		switch step.Kind {
		case "activity":
			if step.Activity == "" || step.ActivityVersion < 1 {
				return fmt.Errorf("step %d has no activity identity", index)
			}
			if !validBindings(step.Inputs, false) || !validBindings(step.Outputs, true) {
				return fmt.Errorf("step %d has invalid activity bindings", index)
			}
		case "timer":
			if step.DelayMillis < 1 || step.DelayMillis > int64((24*time.Hour)/time.Millisecond) {
				return fmt.Errorf("step %d must have a delay between one millisecond and one day", index)
			}
		case "event":
			if step.EventName == "" || step.EventKey == "" || step.Destination == "" {
				return fmt.Errorf("step %d has an incomplete event subscription", index)
			}
		case "branch":
			branch := step.Branch
			if branch == nil || branch.Key == "" ||
				branch.IfTrue <= index || branch.IfTrue > len(definition.Steps) ||
				branch.IfFalse <= index || branch.IfFalse > len(definition.Steps) {
				return fmt.Errorf("step %d has an invalid forward branch", index)
			}
		default:
			return fmt.Errorf("step %d has unsupported kind %q", index, step.Kind)
		}
	}
	return nil
}

func validBindings(bindings map[string]string, uniqueDestinations bool) bool {
	destinations := make(map[string]bool, len(bindings))
	for field, key := range bindings {
		if field == "" || key == "" || strings.HasPrefix(field, "__hub") ||
			(uniqueDestinations && destinations[key]) {
			return false
		}
		destinations[key] = true
	}
	return true
}

type Snapshot struct {
	FormatVersion int        `json:"formatVersion"`
	StepIndex     int        `json:"stepIndex"`
	Status        string     `json:"status"`
	Data          Data       `json:"data"`
	WakeAt        *time.Time `json:"wakeAt,omitempty"`
	Error         string     `json:"error,omitempty"`
}

type Message struct {
	ID          int64
	PointerID   string
	Kind        string
	DispatchKey string
	Result      Data
	Error       string
	EventData   json.RawMessage
}

type Activity struct {
	PointerID   string
	DispatchKey string
	Name        string
	Version     int
	Input       Data
}

type Subscription struct {
	PointerID string
	Name      string
	Key       string
}

type Decision struct {
	Snapshot     Snapshot
	Activity     *Activity
	Subscription *Subscription
	Consumed     []int64
}

type Runtime struct {
	WorkflowID string
	Snapshot   *Snapshot
	Input      Data
	Inbox      []Message
	DecisionAt time.Time
}

// Decide computes one state transition. The caller persists the decision, inbox
// consumption, and effects together, under the Hub's revision and lease fencing.
func Decide(definition Definition, runtime Runtime) (Decision, error) {
	if err := definition.Validate(); err != nil {
		return Decision{}, err
	}
	if runtime.WorkflowID == "" || runtime.DecisionAt.IsZero() {
		return Decision{}, fmt.Errorf("workflow identity and decision time are required")
	}

	if runtime.Snapshot == nil {
		// Persist initialization before issuing any external effect.
		return Decision{Snapshot: Snapshot{FormatVersion: FormatVersion, Status: "Runnable", Data: copyData(runtime.Input)}}, nil
	}
	snapshot := *runtime.Snapshot
	if snapshot.FormatVersion != FormatVersion || snapshot.StepIndex < 0 || snapshot.StepIndex > len(definition.Steps) {
		return Decision{}, fmt.Errorf("invalid portable snapshot version or step")
	}
	snapshot.Data = copyData(snapshot.Data)
	decision := Decision{Snapshot: snapshot}
	switch snapshot.Status {
	case "Complete", "Failed":
		return decision, nil
	case "Runnable", "Waiting":
	default:
		return Decision{}, fmt.Errorf("unsupported snapshot status %q", snapshot.Status)
	}
	if snapshot.StepIndex == len(definition.Steps) {
		return Decision{}, fmt.Errorf("nonterminal snapshot is past its last step")
	}

	step := definition.Steps[snapshot.StepIndex]
	if step.Kind == "branch" {
		if snapshot.Status != "Runnable" {
			return Decision{}, fmt.Errorf("portable branch must be runnable")
		}
		value := bytes.TrimSpace(snapshot.Data[step.Branch.Key])
		switch string(value) {
		case "true":
			setNext(&decision, step.Branch.IfTrue, len(definition.Steps))
		case "false":
			setNext(&decision, step.Branch.IfFalse, len(definition.Steps))
		default:
			decision.Snapshot.Status = "Failed"
			decision.Snapshot.WakeAt = nil
			decision.Snapshot.Error = "branch input must be a JSON boolean"
		}
		return decision, nil
	}

	pointer := fmt.Sprintf("%s:%d", runtime.WorkflowID, snapshot.StepIndex)
	dispatch := pointer + ":1"

	if snapshot.Status == "Runnable" {
		decision.Snapshot.Status = "Waiting"
		switch step.Kind {
		case "activity":
			input := make(Data, len(step.Inputs))
			for _, field := range slices.Sorted(maps.Keys(step.Inputs)) {
				key := step.Inputs[field]
				value, ok := snapshot.Data[key]
				if !ok {
					return Decision{}, fmt.Errorf("activity input %q is missing", key)
				}
				input[field] = bytes.Clone(value)
			}
			decision.Activity = &Activity{PointerID: pointer, DispatchKey: dispatch, Name: step.Activity, Version: step.ActivityVersion, Input: input}
		case "event":
			decision.Subscription = &Subscription{PointerID: pointer, Name: step.EventName, Key: step.EventKey}
		case "timer":
			wakeAt := runtime.DecisionAt.UTC().Add(time.Duration(step.DelayMillis) * time.Millisecond)
			decision.Snapshot.WakeAt = &wakeAt
		}
		return decision, nil
	}

	switch step.Kind {
	case "timer":
		if snapshot.WakeAt == nil {
			return Decision{}, fmt.Errorf("waiting timer has no deadline")
		}
		if runtime.DecisionAt.Before(*snapshot.WakeAt) {
			return decision, nil
		}
		advance(&decision, len(definition.Steps))
	case "activity", "event":
		for _, message := range runtime.Inbox {
			if message.Kind != step.Kind || message.PointerID != pointer ||
				(step.Kind == "activity" && message.DispatchKey != dispatch) {
				continue
			}
			if message.ID < 1 {
				return Decision{}, fmt.Errorf("invalid portable inbox identity")
			}
			decision.Consumed = []int64{message.ID}
			if step.Kind == "activity" {
				if message.Error != "" {
					decision.Snapshot.Status = "Failed"
					decision.Snapshot.Error = message.Error
					return decision, nil
				}
				outputs := make(Data, len(step.Outputs))
				for _, field := range slices.Sorted(maps.Keys(step.Outputs)) {
					key := step.Outputs[field]
					value, ok := message.Result[field]
					if !ok || !json.Valid(value) {
						decision.Snapshot.Status = "Failed"
						decision.Snapshot.Error = fmt.Sprintf("activity output %q is missing or invalid", field)
						return decision, nil
					}
					outputs[key] = bytes.Clone(value)
				}
				maps.Copy(decision.Snapshot.Data, outputs)
			} else {
				if !json.Valid(message.EventData) {
					return Decision{}, fmt.Errorf("invalid portable event JSON")
				}
				decision.Snapshot.Data[step.Destination] = bytes.Clone(message.EventData)
			}
			advance(&decision, len(definition.Steps))
			break
		}
	}

	return decision, nil
}

func advance(decision *Decision, steps int) {
	setNext(decision, decision.Snapshot.StepIndex+1, steps)
}

func setNext(decision *Decision, next, steps int) {
	decision.Snapshot.WakeAt = nil
	decision.Snapshot.StepIndex = next
	decision.Snapshot.Status = "Runnable"
	if next == steps {
		decision.Snapshot.Status = "Complete"
	}
}

func copyData(data Data) Data {
	copied := make(Data, len(data))
	for key, value := range data {
		copied[key] = bytes.Clone(value)
	}
	return copied
}
