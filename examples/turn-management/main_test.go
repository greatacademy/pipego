package main

import (
	"testing"
	"time"
)

func TestTurnManagementExample(t *testing.T) {
	stats, err := runTurnManagementDemo(t.Context())
	if err != nil {
		t.Fatalf("runTurnManagementDemo: %v", err)
	}
	if stats.FalseResumes != 1 {
		t.Fatalf("FalseResumes = %d, want 1", stats.FalseResumes)
	}
	if stats.ConfirmedBargeIns != 1 {
		t.Fatalf("ConfirmedBargeIns = %d, want 1", stats.ConfirmedBargeIns)
	}
	if stats.RecommendedDelay < 300*time.Millisecond || stats.RecommendedDelay > 2500*time.Millisecond {
		t.Fatalf("RecommendedDelay %v out of [300ms, 2500ms]", stats.RecommendedDelay)
	}
	if !stats.TurnLimitHit {
		t.Fatalf("expected UserTurnLimitStrategy to trigger at 6 words")
	}
}
