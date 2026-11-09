package telemetry_test

import (
	"testing"
	"time"

	"github.com/canonical/go-dqlite/v3/telemetry"
)

func TestOptionsValidation(t *testing.T) {
	cases := []struct {
		name string
		opts telemetry.Options
	}{
		{"CaptureSQL requires OnStatement", telemetry.Options{CaptureSQL: true}},
		{"OnDropped requires OnStatement", telemetry.Options{OnDropped: func(uint64) {}}},
		{"SlowStatementThreshold requires OnStatement", telemetry.Options{SlowStatementThreshold: time.Second}},
		{"SlowStatementThreshold requires CaptureSQL", telemetry.Options{
			OnStatement:            func(telemetry.StatementEvent) {},
			SlowStatementThreshold: time.Second,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := telemetry.New(tc.opts)
			if err == nil {
				_ = c.Close()
				t.Fatalf("New() = nil error, want validation error")
			}
		})
	}
}

func TestCollectorLifecycleNoCallback(t *testing.T) {
	c, err := telemetry.New(telemetry.Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Attach(nil); err == nil {
		t.Fatalf("Attach(nil) = nil, want error")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Closing twice must be a no-op.
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
