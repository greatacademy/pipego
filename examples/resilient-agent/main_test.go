package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/eval"
)

func TestResilientAgentExample(t *testing.T) {
	report, active, err := runResilientAgentDemo(t.Context())
	if err != nil {
		t.Fatalf("runResilientAgentDemo: %v", err)
	}
	if active != "backup-llm" {
		t.Fatalf("expected failover to backup-llm, got %q", active)
	}

	var buf bytes.Buffer
	if err := report.WriteJSON(&buf); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	raw := buf.String()
	if strings.Contains(raw, "415-555-0142") || strings.Contains(raw, "user@example.com") {
		t.Fatalf("PII leaked into resilient-agent report: %s", raw)
	}

	if err := eval.ExpectEvents(report.Events).
		NextMessage("user", "[REDACTED_PHONE]").
		NextMessage("assistant", "[REDACTED_EMAIL]").
		NoMoreEvents().
		Err(); err != nil {
		t.Fatalf("unexpected report timeline: %v", err)
	}
}
