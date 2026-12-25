package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

func TestOffboardingSuccessKeepsDefinitionAndDurableSnapshot(t *testing.T) {
	workflow := offboardingWorkflow()
	runtime := sdk.WorkflowRuntime{ID: "fixture-id", DefinitionID: offboardingID, Version: 1,
		Input: json.RawMessage(`{"tenantId":" tenant-1 ","validated":false,"accessRevoked":false,"resourcesRemoved":false}`)}
	var allHistory []sdk.WorkflowHistory
	for i := 0; i < 3; i++ {
		decision, err := workflow.Decide(context.Background(), runtime)
		if err != nil {
			t.Fatal(err)
		}
		allHistory = append(allHistory, decision.History...)
		raw, err := json.Marshal(decision.Snapshot)
		if err != nil {
			t.Fatal(err)
		}
		runtime.Snapshot, runtime.Input = raw, nil
		if i < 2 && (!decision.Runnable || decision.Status != "Runnable") {
			t.Fatalf("step %d did not durably continue: %#v", i, decision)
		}
		if i == 2 && (decision.Status != "Complete" || decision.Runnable) {
			t.Fatalf("unexpected final decision: %#v", decision)
		}
	}
	if len(allHistory) != 3 {
		t.Fatalf("expected one ordered history event per successful step, got %#v", allHistory)
	}
	for i, h := range allHistory {
		if h.StepID != i || h.EventType != "StepCompleted" {
			t.Fatalf("history[%d]=%#v", i, h)
		}
	}
	var state offboardingSnapshot
	if err := json.Unmarshal(runtime.Snapshot, &state); err != nil {
		t.Fatal(err)
	}
	if state.Format != offboardingFormat || state.Step != 3 || state.Data.TenantID != " tenant-1 " ||
		!state.Data.Validated || !state.Data.AccessRevoked || !state.Data.ResourcesRemoved {
		t.Fatalf("unexpected final snapshot: %#v", state)
	}
	if workflow.DefinitionID != "tenant-offboarding-fast" || workflow.Version != 1 || workflow.StepCount != 3 {
		t.Fatalf("definition identity changed: %#v", workflow)
	}
	metadata := workflow.Metadata.(map[string]any)
	steps := metadata["steps"].([]any)
	if metadata["runtimeKind"] != offboardingFormat || len(steps) != len(stepNames) {
		t.Fatalf("unexpected generated definition metadata: %#v", metadata)
	}
	for i, item := range steps {
		step := item.(map[string]any)
		if step["stepId"] != i || step["name"] != stepNames[i] || step["kind"] != "Activity" {
			t.Fatalf("metadata step[%d]=%#v", i, step)
		}
	}
}

func TestInvalidOffboardingInputsRetryFromPersistedLegacySnapshot(t *testing.T) {
	workflow := offboardingWorkflow()
	for _, input := range []string{`{}`, `{"tenantId":null}`, `{"tenantId":""}`, `{"tenantId":"  \t "}`, `{"tenantId":"\u00a0"}`, `null`, `[]`} {
		runtime := sdk.WorkflowRuntime{ID: "fixture-id", DefinitionID: offboardingID, Version: 1, Input: json.RawMessage(input)}
		decision, err := workflow.Decide(context.Background(), runtime)
		if err != nil {
			t.Fatalf("invalid input %s returned handler error: %v", input, err)
		}
		if decision.Status != "Runnable" || decision.Runnable || decision.Timer == nil || decision.Timer.StepID != 0 ||
			decision.WakeAt == nil || time.Until(*decision.WakeAt) < 59*time.Second || time.Until(*decision.WakeAt) > time.Minute {
			t.Fatalf("invalid input %s decision=%#v", input, decision)
		}
		if len(decision.History) != 3 || decision.History[0].EventType != "StepStarted" ||
			decision.History[1].EventType != "WorkflowError" || decision.History[1].Payload.(map[string]any)["message"] != "TenantId is required" ||
			decision.History[2].EventType != "PointerTransition" {
			t.Fatalf("invalid durable history for %s: %#v", input, decision.History)
		}
		var saved offboardingSnapshot
		encoded, _ := json.Marshal(decision.Snapshot)
		if err := json.Unmarshal(encoded, &saved); err != nil || saved.Format != offboardingFormat || saved.Step != 0 || saved.Attempt != 1 ||
			saved.Data.AccessRevoked || saved.Data.ResourcesRemoved {
			t.Fatalf("invalid input %s saved incompatible retry state %#v err=%v", input, saved, err)
		}
		runtime.Snapshot = encoded
		runtime.Input = nil
		retry, err := workflow.Decide(context.Background(), runtime)
		if err != nil {
			t.Fatal(err)
		}
		var retried offboardingSnapshot
		encodedRetry, _ := json.Marshal(retry.Snapshot)
		if err := json.Unmarshal(encodedRetry, &retried); err != nil || retried.Attempt != 2 || retry.History[1].Attempt != 1 {
			t.Fatalf("legacy retry did not resume: %#v err=%v", retry, err)
		}
	}
}

func TestOffboardingSnapshotFixturesAndCancellation(t *testing.T) {
	workflow := offboardingWorkflow()
	for _, raw := range []string{`{"format":"foreign/v1","step":0}`, `not-json`} {
		if _, err := workflow.Decide(context.Background(), sdk.WorkflowRuntime{Snapshot: json.RawMessage(raw)}); err == nil {
			t.Fatalf("accepted snapshot %s", raw)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := workflow.Decide(ctx, sdk.WorkflowRuntime{Input: json.RawMessage(`{"tenantId":"x"}`)}); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestReadTenantIDSpellingsAndInvalidInputs(t *testing.T) {
	for _, input := range []string{`{"tenantId":"abc"}`, `{"TenantId":"abc"}`} {
		if value, ok := readTenantID(json.RawMessage(input)); !ok || value != "abc" {
			t.Fatalf("readTenantID(%s) = %q, %v", input, value, ok)
		}
	}
}
