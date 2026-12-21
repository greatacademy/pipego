package livekit_test

import (
	"strings"
	"testing"
	"time"

	lk "github.com/greatacademy/pipego/libs/transports/livekit"
)

// source: tests/test_livekit_transport.py
func TestLiveKitTokenAndTransportSetup(t *testing.T) {
	tok, err := lk.GenerateToken("devkey", "secret12345678901234567890123456", "room-1", "pipego-bot", time.Minute)
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	if strings.Count(tok, ".") != 2 {
		t.Fatalf("expected valid JWT with 3 segments, got %q", tok)
	}

	tr := lk.NewTransport(lk.Config{
		RoomName: "room-1",
		Identity: "pipego-bot",
		Token:    tok,
	})
	if tr.Input() == nil || tr.Output() == nil {
		t.Fatalf("expected non-nil Input and Output processors")
	}
	tr.Disconnect()
}
