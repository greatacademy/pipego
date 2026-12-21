package nats_test

import (
	"context"
	"testing"

	"github.com/greatacademy/pipego/libs/bus"
	natsbus "github.com/greatacademy/pipego/libs/bus/nats"
)

func TestNATSSubjectRoutingAndLocalBypass(t *testing.T) {
	nb := natsbus.New(natsbus.Config{SubjectPrefix: "acme.voice"})

	if got, want := nb.SubjectFor(bus.NewMessage(bus.KindJobRequest, "a", "b", nil)), "acme.voice.worker.b"; got != want {
		t.Fatalf("targeted subject: got = %q, want = %q", got, want)
	}
	if got, want := nb.SubjectFor(bus.NewMessage(bus.KindWorkerReady, "a", "", nil)), "acme.voice.broadcast"; got != want {
		t.Fatalf("broadcast subject: got = %q, want = %q", got, want)
	}

	gotLocal := false
	unsub := nb.Subscribe("local-worker", func(_ context.Context, msg bus.Message) error {
		if msg.Payload == "in-proc" {
			gotLocal = true
		}
		return nil
	})
	defer unsub()

	m := bus.NewMessage(bus.KindJobRequest, "caller", "local-worker", "in-proc")
	m.LocalOnly = true
	if err := nb.Publish(t.Context(), m); err != nil {
		t.Fatalf("Publish LocalOnly: %v", err)
	}
	if !gotLocal {
		t.Fatalf("expected LocalOnly message to be delivered in-process without NATS connection")
	}
}
