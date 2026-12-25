package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"
)

const fluentSnapshotFormat = "workflow-core/go-fluent/v1"

// SnapshotCodec adapts builder progress to an application's durable snapshot format.
// Decode must return the state, next step index, and retry attempt for that step.
type SnapshotCodec[T any] struct {
	Input  func(input json.RawMessage) (state T, err error)
	Encode func(state T, nextStep, attempt int) (any, error)
	Decode func(snapshot json.RawMessage) (state T, nextStep, attempt int, err error)
}

type fluentSnapshot[T any] struct {
	Format  string `json:"format"`
	Step    int    `json:"step"`
	Attempt int    `json:"attempt,omitempty"`
	Data    T      `json:"data"`
}

type fluentStep[T any] struct {
	name string
	hand func(context.Context, *T) error
}

// WorkflowBuilder defines an immutable, sequential local workflow.
type WorkflowBuilder[T any] struct {
	id             string
	version        int
	runtimeKind    string
	snapshotFormat string
	inputDecoder   func(json.RawMessage) (T, error)
	steps          []fluentStep[T]
}

// NewWorkflow starts a typed sequential workflow definition.
func NewWorkflow[T any](id string, version int) *WorkflowBuilder[T] {
	return &WorkflowBuilder[T]{id: id, version: version, runtimeKind: fluentSnapshotFormat, snapshotFormat: fluentSnapshotFormat}
}

// WithRuntimeKind sets the runtimeKind published in native definition metadata.
// The builder derives ordered step metadata from StartWith and Then.
func (b *WorkflowBuilder[T]) WithRuntimeKind(kind string) *WorkflowBuilder[T] {
	b.runtimeKind = kind
	return b
}

// WithSnapshotFormat sets the format marker used by the default durable snapshot envelope.
func (b *WorkflowBuilder[T]) WithSnapshotFormat(format string) *WorkflowBuilder[T] {
	b.snapshotFormat = format
	return b
}

// WithInput decodes the initial workflow input into typed step state.
// It can normalize legacy inputs or convert invalid business input into zero state
// so the first step can record a durable workflow failure.
func (b *WorkflowBuilder[T]) WithInput(decode func(json.RawMessage) (T, error)) *WorkflowBuilder[T] {
	b.inputDecoder = decode
	return b
}

// StartWith adds the first step. Build validates that it is present and valid.
func (b *WorkflowBuilder[T]) StartWith(name string, step func(context.Context, *T) error) *WorkflowBuilder[T] {
	return b.Then(name, step)
}

// Then appends a step. The builder copies its step list when built, so later
// edits to the builder do not change an already built definition.
func (b *WorkflowBuilder[T]) Then(name string, step func(context.Context, *T) error) *WorkflowBuilder[T] {
	b.steps = append(b.steps, fluentStep[T]{name: name, hand: step})
	return b
}

// Build compiles the definition to the existing native sdk.Workflow contract.
func (b *WorkflowBuilder[T]) Build() (Workflow, error) {
	return b.BuildWithSnapshot(SnapshotCodec[T]{
		Input: b.inputDecoder,
		Encode: func(state T, nextStep, attempt int) (any, error) {
			return fluentSnapshot[T]{Format: b.snapshotFormat, Step: nextStep, Attempt: attempt, Data: state}, nil
		},
		Decode: func(raw json.RawMessage) (T, int, int, error) {
			var snapshot fluentSnapshot[T]
			if err := json.Unmarshal(raw, &snapshot); err != nil || snapshot.Format != b.snapshotFormat {
				var zero T
				if err == nil {
					err = fmt.Errorf("snapshot format is not %q", b.snapshotFormat)
				}
				return zero, 0, 0, fmt.Errorf("decode fluent workflow snapshot: %w", err)
			}
			return snapshot.Data, snapshot.Step, snapshot.Attempt, nil
		},
	})
}

// BuildWithSnapshot compiles using a caller-owned persisted snapshot contract.
// It is useful when migrating a workflow whose durable snapshots already exist.
func (b *WorkflowBuilder[T]) BuildWithSnapshot(codec SnapshotCodec[T]) (Workflow, error) {
	if strings.TrimSpace(b.id) == "" || b.version < 1 {
		return Workflow{}, fmt.Errorf("workflow ID and positive version are required")
	}
	if strings.TrimSpace(b.runtimeKind) == "" {
		return Workflow{}, fmt.Errorf("runtime kind is required")
	}
	if strings.TrimSpace(b.snapshotFormat) == "" {
		return Workflow{}, fmt.Errorf("snapshot format is required")
	}
	if len(b.steps) == 0 || len(b.steps) > 128 {
		return Workflow{}, fmt.Errorf("workflow must have between 1 and 128 steps")
	}
	if codec.Encode == nil || codec.Decode == nil {
		return Workflow{}, fmt.Errorf("snapshot encoder and decoder are required")
	}
	if codec.Input == nil {
		codec.Input = b.inputDecoder
	}
	steps := append([]fluentStep[T](nil), b.steps...)
	seen := make(map[string]struct{}, len(steps))
	pointers := make(map[string]struct{}, len(steps))
	metadataSteps := make([]any, len(steps))
	for i, step := range steps {
		if strings.TrimSpace(step.name) == "" || step.hand == nil {
			return Workflow{}, fmt.Errorf("step %d requires a name and handler", i)
		}
		if _, exists := seen[step.name]; exists {
			return Workflow{}, fmt.Errorf("duplicate step name %q", step.name)
		}
		seen[step.name] = struct{}{}
		pointer := fluentPointer(step.name)
		if pointer == "" {
			return Workflow{}, fmt.Errorf("step %d name must produce a non-empty pointer ID", i)
		}
		if _, exists := pointers[pointer]; exists {
			return Workflow{}, fmt.Errorf("step name %q collides with another step pointer ID", step.name)
		}
		pointers[pointer] = struct{}{}
		metadataSteps[i] = map[string]any{"stepId": i, "name": step.name, "kind": "Activity"}
	}
	workflow := Workflow{
		DefinitionID: b.id, Version: b.version, StepCount: len(steps),
		Metadata: map[string]any{"executionMode": "native", "runtimeKind": b.runtimeKind, "protocolVersion": 1, "steps": metadataSteps},
	}
	workflow.Decide = func(ctx context.Context, runtime WorkflowRuntime) (WorkflowDecision, error) {
		if err := ctx.Err(); err != nil {
			return WorkflowDecision{}, err
		}
		state, next, attempt, err := decodeFluentState(runtime, codec)
		if err != nil {
			return WorkflowDecision{}, err
		}
		decision := emptyFluentDecision()
		if next == len(steps) {
			decision.Status = "Complete"
			decision.Snapshot, err = codec.Encode(state, next, attempt)
			return decision, err
		}
		if next < 0 || next > len(steps) || attempt < 0 {
			return WorkflowDecision{}, fmt.Errorf("invalid fluent workflow progress step=%d attempt=%d", next, attempt)
		}
		step := steps[next]
		pointer := fluentPointer(step.name)
		if err := ctx.Err(); err != nil {
			return WorkflowDecision{}, err
		}
		if stepErr := step.hand(ctx, &state); stepErr != nil {
			if ctx.Err() != nil {
				return WorkflowDecision{}, ctx.Err()
			}
			nextAttempt := attempt + 1
			due := time.Now().UTC().Add(time.Minute)
			decision.Status, decision.Runnable, decision.WakeAt = "Runnable", false, &due
			decision.Timer = &WorkflowTimer{PointerID: pointer, StepID: next}
			decision.History = []WorkflowHistory{
				{PointerID: pointer, StepID: next, EventType: "StepStarted", Scope: []string{}, Attempt: attempt},
				{PointerID: pointer, StepID: next, EventType: "WorkflowError", Scope: []string{}, Attempt: attempt, Payload: fluentErrorPayload(runtime, step.name, next, stepErr)},
				{PointerID: pointer, StepID: next, EventType: "PointerTransition", Scope: []string{}, Attempt: attempt,
					Payload: map[string]any{"active": true, "status": "Failed", "sleepUntil": due.Format(time.RFC3339Nano)}},
			}
			decision.Snapshot, err = codec.Encode(state, next, nextAttempt)
			return decision, err
		}
		if err := ctx.Err(); err != nil {
			return WorkflowDecision{}, err
		}
		next++
		decision.History = []WorkflowHistory{{PointerID: pointer, StepID: next - 1, EventType: "StepCompleted", Scope: []string{}, Attempt: 1}}
		decision.Snapshot, err = codec.Encode(state, next, 0)
		if err != nil {
			return WorkflowDecision{}, err
		}
		if next == len(steps) {
			decision.Status = "Complete"
		} else {
			decision.Status, decision.Runnable = "Runnable", true
		}
		return decision, nil
	}
	return workflow, nil
}

func emptyFluentDecision() WorkflowDecision {
	return WorkflowDecision{Status: "Runnable", ConsumedInbox: []int64{}, Subscriptions: []WorkflowSubscription{}, Activities: []WorkflowDispatch{}, History: []WorkflowHistory{}, ActiveDispatches: []string{}}
}

func decodeFluentState[T any](runtime WorkflowRuntime, codec SnapshotCodec[T]) (T, int, int, error) {
	if len(runtime.Snapshot) == 0 || string(runtime.Snapshot) == "null" {
		var state T
		var err error
		if len(runtime.Input) != 0 && string(runtime.Input) != "null" {
			if codec.Input != nil {
				state, err = codec.Input(runtime.Input)
			} else {
				err = json.Unmarshal(runtime.Input, &state)
			}
			if err != nil {
				return state, 0, 0, fmt.Errorf("decode workflow input: %w", err)
			}
		}
		return state, 0, 0, nil
	}
	return codec.Decode(runtime.Snapshot)
}

func fluentPointer(name string) string {
	var out strings.Builder
	for _, r := range strings.TrimSpace(name) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			out.WriteRune(unicode.ToLower(r))
			continue
		}
		if out.Len() > 0 && out.String()[out.Len()-1] != '-' {
			out.WriteByte('-')
		}
	}
	return strings.Trim(out.String(), "-")
}

func fluentErrorPayload(runtime WorkflowRuntime, name string, step int, err error) map[string]any {
	return map[string]any{"stepId": step, "message": err.Error(), "version": 1, "reference": nil,
		"eventTimeUtc": time.Now().UTC().Format(time.RFC3339Nano), "executionPointerId": fluentPointer(name),
		"workflowInstanceId": runtime.ID, "workflowDefinitionId": runtime.DefinitionID}
}
