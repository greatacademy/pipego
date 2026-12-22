package main

import (
	"slices"
	"strings"
	"testing"
)

func TestIVRNavigationExample(t *testing.T) {
	summary, err := runIVRNavigationDemo(t.Context())
	if err != nil {
		t.Fatalf("runIVRNavigationDemo: %v", err)
	}
	if !summary.SIPReady {
		t.Fatalf("expected SIP G.722 transport to bind RTP port")
	}
	joined := strings.Join(summary.DigitsPressed, "")
	if !strings.Contains(joined, "2") || !strings.Contains(joined, "4821#") {
		t.Fatalf("expected menu digit '2' and PIN '4821#', got %v", summary.DigitsPressed)
	}
	if !strings.HasSuffix(summary.AggregatedPIN, "4821") {
		t.Fatalf("AggregatedPIN = %q, want suffix 4821", summary.AggregatedPIN)
	}
	if !slices.Contains(summary.Statuses, "completed") {
		t.Fatalf("expected completed IVR status, got %v", summary.Statuses)
	}
	if !slices.Contains(summary.VADStopSecs, 0.8) {
		t.Fatalf("expected conversation VAD stop_secs (0.8) restored after human handoff, got %v", summary.VADStopSecs)
	}
}
