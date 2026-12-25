package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"github.com/thanhhaictld/workflow-core/scaling/sdk/go"
)

const (
	offboardingID     = "tenant-offboarding-fast"
	offboardingFormat = "go-offboarding/v1"
)

var stepNames = []string{"Validate offboarding", "Revoke access", "Remove resources"}

type offboardingData struct {
	TenantID         string `json:"tenantId"`
	Validated        bool   `json:"validated"`
	AccessRevoked    bool   `json:"accessRevoked"`
	ResourcesRemoved bool   `json:"resourcesRemoved"`
}

// This schema predates the fluent builder. Keep it readable so already persisted
// workflows resume with the same step, retry attempt, and business data.
type offboardingSnapshot struct {
	Format  string          `json:"format"`
	Step    int             `json:"step"`
	Attempt int             `json:"attempt,omitempty"`
	Data    offboardingData `json:"data"`
}

func offboardingWorkflow() sdk.Workflow {
	builder := sdk.NewWorkflow[offboardingData](offboardingID, 1).
		StartWith(stepNames[0], func(_ context.Context, data *offboardingData) error {
			if strings.TrimSpace(data.TenantID) == "" {
				return fmt.Errorf("TenantId is required")
			}
			data.Validated = true
			return nil
		}).
		Then(stepNames[1], func(_ context.Context, data *offboardingData) error {
			data.AccessRevoked = true
			return nil
		}).
		Then(stepNames[2], func(_ context.Context, data *offboardingData) error {
			data.ResourcesRemoved = true
			return nil
		}).
		WithRuntimeKind(offboardingFormat).
		WithSnapshotFormat(offboardingFormat).
		WithInput(func(raw json.RawMessage) (offboardingData, error) {
			tenantID, _ := readTenantID(raw)
			return offboardingData{TenantID: tenantID}, nil
		})
	workflow, err := builder.Build()
	if err != nil {
		panic(err) // The static definition above is validated by construction.
	}
	return workflow
}

func readTenantID(input json.RawMessage) (string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(input, &fields) != nil || fields == nil {
		return "", false
	}
	raw, ok := fields["tenantId"]
	if !ok {
		raw, ok = fields["TenantId"]
	}
	if !ok {
		return "", false
	}
	var value *string
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return "", false
	}
	for _, r := range *value {
		if !unicode.IsSpace(r) {
			return *value, true
		}
	}
	return *value, false
}
