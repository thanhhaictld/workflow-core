package main

import (
	"encoding/json"
	"testing"
)

func TestHandler(t *testing.T) {
	for _, input := range []struct {
		raw  string
		want int64
	}{
		{`{"value":21}`, 42},
		{`{"value":0,"Value":42}`, 0},
	} {
		got, err := handle(json.RawMessage(input.raw))
		if err != nil || got != (output{input.want, "go"}) {
			t.Fatalf("handle %s: %+v %v", input.raw, got, err)
		}
	}
	for _, input := range []string{`{}`, `{"Value":2}`, `{"value":null}`, `{"value":"bad"}`} {
		if _, err := handle(json.RawMessage(input)); err == nil {
			t.Fatalf("accepted %s", input)
		}
	}
}
