package main

import (
	"strings"
	"testing"
)

func TestDistributedWorkersExample(t *testing.T) {
	summary, err := runParallelDebateAndFencedDispatch(t.Context())
	if err != nil {
		t.Fatalf("runParallelDebateAndFencedDispatch: %v", err)
	}
	if summary.SelectedWorker != "replica-c" {
		t.Fatalf("SelectedWorker = %q, want replica-c", summary.SelectedWorker)
	}
	if len(summary.Perspectives) != 2 {
		t.Fatalf("expected 2 debate perspectives, got %+v", summary.Perspectives)
	}
	if !strings.HasPrefix(summary.Perspectives["debater-pro"], "PRO") ||
		!strings.HasPrefix(summary.Perspectives["debater-con"], "CON") {
		t.Fatalf("unexpected perspectives: %+v", summary.Perspectives)
	}
}
