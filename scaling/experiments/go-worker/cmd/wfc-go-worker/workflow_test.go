package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

func TestSequenceEffectsUseDurableState(t *testing.T) {
	now := time.Date(2026, time.December, 20, 0, 0, 0, 0, time.UTC)
	r := model.WorkflowRuntime{ID: "workflow", Input: json.RawMessage(`{"value":0,"Value":12,"waitSeconds":5}`)}
	decide := func(when time.Time) model.WorkflowDecision {
		t.Helper()
		decision, err := decideSequence(r, when)
		if err != nil {
			t.Fatal(err)
		}
		state, err := json.Marshal(decision.Snapshot)
		if err != nil {
			t.Fatal(err)
		}
		r.Snapshot = state
		r.Revision++
		return decision
	}
	scheduled := decide(now)
	if scheduled.WakeAt == nil || !scheduled.WakeAt.Equal(now.Add(5*time.Second)) {
		t.Fatalf("timer %v", scheduled)
	}
	// A wakeup before the stored deadline must keep the same timer deadline.
	if early := decide(now.Add(time.Second)); early.WakeAt == nil || !early.WakeAt.Equal(*scheduled.WakeAt) {
		t.Fatalf("timer moved: %v", early)
	}
	dispatch := decide(now.Add(5 * time.Second))
	if len(dispatch.Activities) != 1 || dispatch.Snapshot.(sequenceState).Data.Value != 0 {
		t.Fatalf("dispatch %v", dispatch)
	}
	r.Inbox = []model.WorkflowMessage{{ID: 14, Kind: "Activity", PointerID: "increment", Payload: json.RawMessage(`{"dispatchKey":"increment:1","outputs":{"value":1,"runtime":"dotnet"},"result":{"proceed":true}}`)}}
	subscribed := decide(now.Add(6 * time.Second))
	if len(subscribed.ConsumedInbox) != 1 || subscribed.ConsumedInbox[0] != 14 || len(subscribed.Subscriptions) != 1 {
		t.Fatalf("subscription %v", subscribed)
	}
	r.Inbox = []model.WorkflowMessage{{ID: 15, Kind: "Event", PointerID: "release", Payload: json.RawMessage(`{"approved":true}`)}}
	completed := decide(now.Add(7 * time.Second))
	if completed.Status != "Complete" || len(completed.ConsumedInbox) != 1 || completed.ConsumedInbox[0] != 15 ||
		completed.Snapshot.(sequenceState).Data.Value != 1 {
		t.Fatalf("result %v", completed)
	}
}
