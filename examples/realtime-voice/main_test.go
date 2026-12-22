package main

import (
	"strings"
	"testing"
)

func TestRealtimeVoiceExample(t *testing.T) {
	srv := newMockRealtimeServer()
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	text, nBytes, err := runRealtimeSession(t.Context(), wsURL, "test-key")
	if err != nil {
		t.Fatalf("runRealtimeSession: %v", err)
	}
	if !strings.Contains(text, "Hello from Realtime!") {
		t.Fatalf("unexpected realtime transcript: %q", text)
	}
	if nBytes != 960 {
		t.Fatalf("expected 960 audio bytes, got %d", nBytes)
	}
}
