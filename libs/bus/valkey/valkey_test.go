package valkey_test

import (
	"context"
	"testing"

	"github.com/greatacademy/pipego/libs/bus"
	valkeybus "github.com/greatacademy/pipego/libs/bus/valkey"
)

func TestValkeyChannelRoutingAndLocalBypass(t *testing.T) {
	vb := valkeybus.New(valkeybus.Config{ChannelPrefix: "acme:voice"})

	if got, want := vb.ChannelFor(bus.NewMessage(bus.KindJobRequest, "a", "b", nil)), "acme:voice:worker:b"; got != want {
		t.Fatalf("targeted channel: got = %q, want = %q", got, want)
	}
	if got, want := vb.ChannelFor(bus.NewMessage(bus.KindWorkerReady, "a", "", nil)), "acme:voice:broadcast"; got != want {
		t.Fatalf("broadcast channel: got = %q, want = %q", got, want)
	}

	gotLocal := false
	unsub := vb.Subscribe("w1", func(_ context.Context, msg bus.Message) error {
		if msg.Payload == "ok" {
			gotLocal = true
		}
		return nil
	})
	defer unsub()

	m := bus.NewMessage(bus.KindJobRequest, "caller", "w1", "ok")
	m.LocalOnly = true
	if err := vb.Publish(t.Context(), m); err != nil {
		t.Fatalf("Publish LocalOnly: %v", err)
	}
	if !gotLocal {
		t.Fatalf("expected LocalOnly message delivery")
	}
}
