package sdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	sdk "github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

type counterState struct {
	Values []string `json:"values"`
}

func TestFluentBuilderValidatesDefinitions(t *testing.T) {
	step := func(context.Context, *counterState) error { return nil }
	for name, build := range map[string]func() (sdk.Workflow, error){
		"empty id": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState](" ", 1).StartWith("one", step).Build()
		},
		"version": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 0).StartWith("one", step).Build()
		},
		"missing first": func() (sdk.Workflow, error) { return sdk.NewWorkflow[counterState]("valid", 1).Build() },
		"empty name": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 1).StartWith(" ", step).Build()
		},
		"missing handler": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 1).StartWith("one", nil).Build()
		},
		"duplicate name": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 1).StartWith("one", step).Then("one", step).Build()
		},
		"empty pointer": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 1).StartWith("!!!", step).Build()
		},
		"colliding pointers": func() (sdk.Workflow, error) {
			return sdk.NewWorkflow[counterState]("valid", 1).StartWith("one step", step).Then("one-step", step).Build()
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := build(); err == nil {
				t.Fatal("invalid definition was accepted")
			}
		})
	}
}

func TestFluentWorkflowCommitsStepsAndResumesAfterFailure(t *testing.T) {
	firstCalls, secondCalls, thirdCalls := 0, 0, 0
	secondShouldFail := true
	builder := sdk.NewWorkflow[counterState]("typed-flow", 4).
		StartWith("append first", func(_ context.Context, state *counterState) error {
			firstCalls++
			state.Values = append(state.Values, "first")
			return nil
		}).
		Then("append second", func(_ context.Context, state *counterState) error {
			secondCalls++
			if secondShouldFail {
				return errors.New("temporary problem")
			}
			state.Values = append(state.Values, "second")
			return nil
		}).
		Then("append third", func(_ context.Context, state *counterState) error {
			thirdCalls++
			state.Values = append(state.Values, "third")
			return nil
		})
	workflow, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	builder.Then("later builder edit", func(context.Context, *counterState) error { return nil })
	if workflow.StepCount != 3 {
		t.Fatalf("built definition changed after Build: %d steps", workflow.StepCount)
	}
	if workflow.DefinitionID != "typed-flow" || workflow.Version != 4 {
		t.Fatalf("identity=%s v%d", workflow.DefinitionID, workflow.Version)
	}

	runtime := sdk.WorkflowRuntime{ID: "run-1", HubID: "hub", DefinitionID: workflow.DefinitionID, Version: workflow.Version,
		Input: json.RawMessage(`{"values":[]}`)}
	decision, err := workflow.Decide(context.Background(), runtime)
	if err != nil || decision.Status != "Runnable" || !decision.Runnable || len(decision.History) != 1 || decision.History[0].StepID != 0 {
		t.Fatalf("first step decision=%#v err=%v", decision, err)
	}
	runtime.Snapshot = mustJSON(t, decision.Snapshot)
	runtime.Input = nil
	decision, err = workflow.Decide(context.Background(), runtime)
	if err != nil || decision.Runnable || decision.Timer == nil || decision.Timer.StepID != 1 || decision.WakeAt == nil ||
		time.Until(*decision.WakeAt) < 59*time.Second || len(decision.History) != 3 || decision.History[1].EventType != "WorkflowError" {
		t.Fatalf("failed step decision=%#v err=%v", decision, err)
	}
	runtime.Snapshot = mustJSON(t, decision.Snapshot)
	secondShouldFail = false
	decision, err = workflow.Decide(context.Background(), runtime)
	if err != nil || decision.Status != "Runnable" || !decision.Runnable || decision.History[0].StepID != 1 {
		t.Fatalf("retried step decision=%#v err=%v", decision, err)
	}
	runtime.Snapshot = mustJSON(t, decision.Snapshot)
	decision, err = workflow.Decide(context.Background(), runtime)
	if err != nil || decision.Status != "Complete" || decision.Runnable || decision.History[0].StepID != 2 {
		t.Fatalf("final step decision=%#v err=%v", decision, err)
	}
	if firstCalls != 1 || secondCalls != 2 || thirdCalls != 1 {
		t.Fatalf("successful work repeated or steps skipped: first=%d second=%d third=%d", firstCalls, secondCalls, thirdCalls)
	}
	var final struct {
		Data counterState `json:"data"`
		Step int          `json:"step"`
	}
	if err := json.Unmarshal(mustJSON(t, decision.Snapshot), &final); err != nil {
		t.Fatal(err)
	}
	if final.Step != 3 || len(final.Data.Values) != 3 || final.Data.Values[0] != "first" || final.Data.Values[2] != "third" {
		t.Fatalf("final durable state=%#v", final)
	}
}

func TestFluentWorkflowCancellationAndSnapshotValidation(t *testing.T) {
	workflow, err := sdk.NewWorkflow[counterState]("cancel-flow", 1).
		StartWith("one", func(context.Context, *counterState) error { return nil }).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := workflow.Decide(ctx, sdk.WorkflowRuntime{Input: json.RawMessage(`{}`)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error=%v", err)
	}
	if _, err := workflow.Decide(context.Background(), sdk.WorkflowRuntime{Snapshot: json.RawMessage(`{"format":"foreign"}`)}); err == nil {
		t.Fatal("foreign snapshot accepted")
	}
}

func mustJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
