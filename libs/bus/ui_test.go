package bus

import (
	"context"
	"testing"
	"time"
)

func TestUIChannelAndCodecRoundTrip(t *testing.T) {
	ctx := context.Background()
	b := NewAsyncQueueBus()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Stop(ctx) }()

	backendUI := NewUIChannel(b, "agent-worker")
	frontUI := NewUIChannel(b, "web-ui")

	gotCh := make(chan UIPayload, 4)
	unsub := frontUI.SubscribeUI("web-ui", func(_ context.Context, _ Message, ui UIPayload) error {
		gotCh <- ui
		return nil
	})
	defer unsub()

	if err := backendUI.PublishState(ctx, "web-ui", "transcript-panel", map[string]any{"status": "listening"}); err != nil {
		t.Fatalf("PublishState: %v", err)
	}
	if err := backendUI.PublishToast(ctx, "web-ui", "info", "Connected to agent"); err != nil {
		t.Fatalf("PublishToast: %v", err)
	}

	var first UIPayload
	select {
	case first = <-gotCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for UI state message")
	}
	if first.UIKind != KindUIStateUpdate || first.Component != "transcript-panel" || first.State["status"] != "listening" {
		t.Fatalf("unexpected UI state payload: %#v", first)
	}

	// Verify wire EncodeMessage / DecodeMessage round-trip for UIPayload.
	orig := NewMessage(KindUIAction, "web-ui", "agent-worker", UIPayload{
		UIKind:    KindUIAction,
		Component: "mute-btn",
		Action:    "toggle",
		State:     map[string]any{"muted": true},
	})
	wire, err := EncodeMessage(orig)
	if err != nil {
		t.Fatalf("EncodeMessage: %v", err)
	}
	decoded, err := DecodeMessage(wire)
	if err != nil {
		t.Fatalf("DecodeMessage: %v", err)
	}
	if decoded.Kind != KindUIAction {
		t.Fatalf("expected KindUIAction, got %q", decoded.Kind)
	}
	ui, ok := ExtractUIPayload(decoded)
	if !ok || ui.Component != "mute-btn" || ui.Action != "toggle" {
		t.Fatalf("unexpected decoded UI payload: %#v (ok=%v)", ui, ok)
	}
}
