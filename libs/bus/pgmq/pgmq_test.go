package pgmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/bus"
)

func TestPGMQBusTargetedBroadcastAndVTRetry(t *testing.T) {
	ctx := context.Background()
	drv := NewMemoryDriver()

	busA := New(drv, Config{QueuePrefix: "test", PollInterval: 10 * time.Millisecond, VisibilityTimeout: 1})
	busB := New(drv, Config{QueuePrefix: "test", PollInterval: 10 * time.Millisecond, VisibilityTimeout: 1})

	gotB := make(chan bus.Message, 4)
	var attempts atomic.Int32
	unsubB := busB.Subscribe("worker_b", func(_ context.Context, msg bus.Message) error {
		if msg.JobName == "retry_me" && attempts.Add(1) == 1 {
			return errors.New("transient failure triggers VT redelivery")
		}
		gotB <- msg
		return nil
	})
	defer unsubB()

	unsubA := busA.Subscribe("worker_a", func(_ context.Context, _ bus.Message) error {
		return nil
	})
	defer unsubA()

	if err := busA.RegisterPeerQueues(ctx, "worker_b"); err != nil {
		t.Fatalf("RegisterPeerQueues: %v", err)
	}
	if err := busA.Start(ctx); err != nil {
		t.Fatalf("busA.Start: %v", err)
	}
	defer func() { _ = busA.Stop(ctx) }()
	if err := busB.Start(ctx); err != nil {
		t.Fatalf("busB.Start: %v", err)
	}
	defer func() { _ = busB.Stop(ctx) }()

	// 1. Broadcast from worker_a -> delivered to worker_b
	if err := busA.Publish(ctx, bus.NewMessage(bus.KindWorkerReady, "worker_a", "", map[string]any{"ok": true})); err != nil {
		t.Fatalf("Publish broadcast: %v", err)
	}
	select {
	case m := <-gotB:
		if m.Kind != bus.KindWorkerReady || m.Source != "worker_a" {
			t.Fatalf("unexpected broadcast msg: %#v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for PGMQ broadcast")
	}

	// 2. Targeted message with VT retry on first handler failure
	req := bus.NewMessage(bus.KindJobRequest, "worker_a", "worker_b", map[string]any{"task": "summarize"})
	req.JobName = "retry_me"
	if err := busA.Publish(ctx, req); err != nil {
		t.Fatalf("Publish targeted: %v", err)
	}
	select {
	case m := <-gotB:
		if m.JobName != "retry_me" || attempts.Load() < 2 {
			t.Fatalf("expected redelivery after VT expiry, got attempts=%d msg=%#v", attempts.Load(), m)
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for PGMQ VT redelivery")
	}
}
