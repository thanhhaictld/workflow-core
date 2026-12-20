package main

import (
	"encoding/json"
	"os"
	"testing"
)

func TestPortableContractFixture(t *testing.T) {
	document, err := os.ReadFile("../../testdata/portable-contract.json")
	if err != nil {
		t.Fatal(err)
	}

	var fixture struct {
		Snapshot struct {
			Data              map[string]json.RawMessage `json:"data"`
			ExecutionPointers []struct {
				PersistenceKind string            `json:"persistenceKind"`
				PersistenceData map[string]string `json:"persistenceData"`
				EventKind       string            `json:"eventKind"`
				EventData       string            `json:"eventData"`
			} `json:"executionPointers"`
		} `json:"snapshot"`
		ActivityInput  json.RawMessage `json:"activityInput"`
		ActivityOutput output          `json:"activityOutput"`
	}
	if err := json.Unmarshal(document, &fixture); err != nil {
		t.Fatal(err)
	}

	data := fixture.Snapshot.Data
	for key, want := range map[string]uint64{
		"OrderID": 18446744073709551615,
		"orderID": 9007199254740993,
	} {
		var got uint64
		if err := json.Unmarshal(data[key], &got); err != nil || got != want {
			t.Fatalf("%s = %d, want %d: %v", key, got, want, err)
		}
	}

	var tag string
	if err := json.Unmarshal(data["$type"], &tag); err != nil || tag != "System.Diagnostics.Process, System.Diagnostics.Process" {
		t.Fatalf("unexpected application metadata %q: %v", tag, err)
	}

	pointers := fixture.Snapshot.ExecutionPointers
	if len(pointers) != 1 {
		t.Fatalf("got %d execution pointers, want one", len(pointers))
	}
	pointer := pointers[0]
	const timestamp = "2026-12-14T00:00:00+07:00"
	if pointer.PersistenceKind != "json" || pointer.EventKind != "json" ||
		pointer.PersistenceData["ResumeAt"] != timestamp || pointer.EventData != timestamp {
		t.Fatalf("unexpected pointer %+v", pointer)
	}

	got, err := handle(fixture.ActivityInput)
	if err != nil || got != fixture.ActivityOutput {
		t.Fatalf("activity result %+v, want %+v: %v", got, fixture.ActivityOutput, err)
	}
}
