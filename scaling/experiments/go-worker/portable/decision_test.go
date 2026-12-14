package portable

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestSequentialDecisionsRetainExactDataAndDurableWaits(t *testing.T) {
	var fixture struct {
		WorkflowID       string          `json:"workflowId"`
		DecisionAt       time.Time       `json:"decisionAt"`
		Definition       Definition      `json:"definition"`
		Input            Data            `json:"input"`
		ActivityInput    Data            `json:"activityInput"`
		ActivityResult   Data            `json:"activityResult"`
		ExpectedDeadline time.Time       `json:"expectedDeadline"`
		EventData        json.RawMessage `json:"eventData"`
		FinalData        Data            `json:"finalData"`
	}
	raw, err := os.ReadFile("testdata/sequential.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	definition := fixture.Definition
	run := Runtime{WorkflowID: fixture.WorkflowID, DecisionAt: fixture.DecisionAt, Input: fixture.Input}
	next := func() Decision {
		t.Helper()
		decision, err := Decide(definition, run)
		if err != nil {
			t.Fatal(err)
		}
		run.Snapshot = &decision.Snapshot
		run.Inbox = nil
		return decision
	}

	start := next()
	if start.Snapshot.Status != "Runnable" || start.Activity != nil {
		t.Fatalf("invalid initialization %+v", start)
	}
	scheduled := next()
	if scheduled.Activity == nil || scheduled.Activity.DispatchKey != "run-1:0:1" ||
		!reflect.DeepEqual(scheduled.Activity.Input, fixture.ActivityInput) {
		t.Fatalf("unexpected dispatch %+v", scheduled.Activity)
	}
	duplicate, err := Decide(definition, Runtime{WorkflowID: run.WorkflowID, DecisionAt: run.DecisionAt, Snapshot: &start.Snapshot})
	if err != nil || !reflect.DeepEqual(duplicate, scheduled) {
		t.Fatalf("repeating a decision changed its effects %+v %v", duplicate, err)
	}

	run.Inbox = []Message{
		{ID: 1, PointerID: "run-1:0", Kind: "activity", DispatchKey: "stale"},
		{ID: 2, PointerID: "run-1:0", Kind: "activity", DispatchKey: scheduled.Activity.DispatchKey,
			Result: fixture.ActivityResult},
	}
	activity := next()
	if !reflect.DeepEqual(activity.Consumed, []int64{2}) || activity.Snapshot.Status != "Runnable" ||
		string(activity.Snapshot.Data["Result"]) != "9007199254740993" || scheduled.Snapshot.Data["Result"] != nil {
		t.Fatalf("unexpected activity result %+v", activity)
	}

	timer := next()
	deadline := fixture.ExpectedDeadline
	if timer.Snapshot.WakeAt == nil || !timer.Snapshot.WakeAt.Equal(deadline) {
		t.Fatalf("incorrect timer deadline %+v", timer)
	}
	run.DecisionAt = deadline.Add(-time.Millisecond)
	early := next()
	if early.Snapshot.Status != "Waiting" || !early.Snapshot.WakeAt.Equal(deadline) {
		t.Fatalf("early retry changed timer %+v", early)
	}
	run.DecisionAt = deadline
	elapsed := next()
	if elapsed.Snapshot.Status != "Runnable" || elapsed.Snapshot.WakeAt != nil {
		t.Fatalf("timer did not advance %+v", elapsed)
	}

	wait := next()
	if wait.Subscription == nil || *wait.Subscription != (Subscription{PointerID: "run-1:2", Name: "approved", Key: "example"}) {
		t.Fatalf("wrong subscription %+v", wait.Subscription)
	}
	run.Inbox = []Message{{ID: 3, PointerID: "run-1:2", Kind: "event", EventData: fixture.EventData}}
	event := next()
	if event.Snapshot.Status != "Complete" || !reflect.DeepEqual(event.Snapshot.Data, fixture.FinalData) ||
		!reflect.DeepEqual(event.Consumed, []int64{3}) {
		t.Fatalf("wrong final state %+v", event)
	}
}

func TestMissingOutputCannotPartiallyApplyBindings(t *testing.T) {
	definition := Definition{
		FormatVersion: 1, ID: "portable-example", Version: 1,
		Steps: []Step{{Kind: "activity", Activity: "read-value", ActivityVersion: 1,
			Outputs: map[string]string{"a": "applied", "b": "missing"}}},
	}
	run := Runtime{
		WorkflowID: "run-1", DecisionAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Snapshot: &Snapshot{FormatVersion: 1, Status: "Waiting", Data: Data{}},
		Inbox: []Message{{ID: 1, PointerID: "run-1:0", Kind: "activity", DispatchKey: "run-1:0:1",
			Result: Data{"a": json.RawMessage("42")}}},
	}
	decision, err := Decide(definition, run)
	if err != nil || decision.Snapshot.Status != "Failed" || len(decision.Snapshot.Data) != 0 ||
		!reflect.DeepEqual(decision.Consumed, []int64{1}) {
		t.Fatalf("unexpected invalid-output result %+v %v", decision, err)
	}
	definition.FormatVersion++
	if _, err := Decide(definition, run); err == nil {
		t.Fatal("unsupported definition version was accepted")
	}
}

func TestBranchVectorSelectsOnlyOneDurablePath(t *testing.T) {
	var fixture struct {
		WorkflowID string
		DecisionAt time.Time
		Definition Definition
		Cases      []struct {
			Name   string
			Input  Data
			Next   int
			Status string
		}
	}
	raw, err := os.ReadFile("testdata/branch.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, test := range fixture.Cases {
		t.Run(test.Name, func(t *testing.T) {
			start := Snapshot{FormatVersion: FormatVersion, Status: "Runnable", Data: test.Input}
			run := Runtime{WorkflowID: fixture.WorkflowID, Snapshot: &start, DecisionAt: fixture.DecisionAt}
			chosen, err := Decide(fixture.Definition, run)
			if err != nil || chosen.Snapshot.StepIndex != test.Next || chosen.Snapshot.Status != test.Status ||
				chosen.Activity != nil || chosen.Subscription != nil || !reflect.DeepEqual(test.Input, chosen.Snapshot.Data) {
				t.Fatalf("unexpected branch decision: %+v, %v", chosen, err)
			}
			if test.Status == "Failed" && chosen.Snapshot.Error != "branch input must be a JSON boolean" {
				t.Fatalf("unexpected branch failure: %s", chosen.Snapshot.Error)
			}
			if test.Status == "Runnable" {
				run.Snapshot = &chosen.Snapshot
				wait, err := Decide(fixture.Definition, run)
				expected := Subscription{PointerID: "branch-run:1", Name: "reviewed", Key: "demo"}
				if err != nil || wait.Subscription == nil || *wait.Subscription != expected {
					t.Fatalf("selected review step was not scheduled: %+v, %v", wait, err)
				}
			}
		})
	}
	fixture.Definition.Steps[0].Branch.IfTrue = 0
	if err := fixture.Definition.Validate(); err == nil {
		t.Fatal("branch back to the current step was accepted")
	}
}
