package main

import (
	"os"
	"testing"
)

func TestObservabilityAudioExample(t *testing.T) {
	res, err := runObservabilityAndAudioDemo(t.Context(), t.TempDir())
	if err != nil {
		t.Fatalf("runObservabilityAndAudioDemo: %v", err)
	}
	if res.FramesPushed == 0 || res.Interruptions < 1 {
		t.Fatalf("unexpected OTel counters: frames=%d interruptions=%d", res.FramesPushed, res.Interruptions)
	}
	if res.WAVBytes <= 44 {
		t.Fatalf("expected non-empty WAV recording (>44B header), got %d", res.WAVBytes)
	}
	data, err := os.ReadFile(res.WAVPath)
	if err != nil || string(data[:4]) != "RIFF" {
		t.Fatalf("expected valid RIFF WAV on disk: err=%v", err)
	}
	if res.Report.PromptTokens != 20 || res.Report.CompletionTokens != 8 {
		t.Fatalf("unexpected report token totals: prompt=%d compl=%d", res.Report.PromptTokens, res.Report.CompletionTokens)
	}
}
