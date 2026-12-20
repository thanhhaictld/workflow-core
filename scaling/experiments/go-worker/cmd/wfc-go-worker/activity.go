package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhhaictld/workflow-core/scaling/experiments/go-worker/model"
)

type output struct {
	Value   int64  `json:"value"`
	Runtime string `json:"runtime"`
}

func doubleActivity() model.Activity {
	return model.Activity{
		Type: "double", Version: 1,
		Handle: func(_ context.Context, t model.Task) (any, error) { return handle(t.Payload) },
	}
}

func handle(raw json.RawMessage) (output, error) {
	var in map[string]json.RawMessage
	if err := json.Unmarshal(raw, &in); err != nil {
		return output{}, err
	}
	var value *int64
	if json.Unmarshal(in["value"], &value) != nil || value == nil {
		return output{}, fmt.Errorf("missing or invalid value")
	}
	if *value > 1<<60 || *value < -(1<<60) {
		return output{}, fmt.Errorf("input out of range")
	}
	return output{2 * *value, "go"}, nil
}

func delayedHandler(delay time.Duration, handle model.ActivityHandler) model.ActivityHandler {
	return func(ctx context.Context, task model.Task) (any, error) {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return handle(ctx, task)
		}
	}
}
