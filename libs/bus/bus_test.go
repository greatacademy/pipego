package bus_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/bus"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestAsyncQueueBusRoutingAndPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wb := bus.NewAsyncQueueBus()
		if err := wb.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = wb.Stop(context.Background()) }()

		var mu sync.Mutex
		var gotA, gotB []string
		done := make(chan struct{})

		wb.Subscribe("worker-a", func(_ context.Context, msg bus.Message) error {
			mu.Lock()
			gotA = append(gotA, string(msg.Kind))
			mu.Unlock()
			return nil
		})
		wb.Subscribe("worker-b", func(_ context.Context, msg bus.Message) error {
			mu.Lock()
			gotB = append(gotB, string(msg.Kind))
			if len(gotB) == 2 {
				close(done)
			}
			mu.Unlock()
			return nil
		})

		_ = wb.Publish(t.Context(), bus.NewMessage(bus.KindJobRequest, "worker-a", "worker-b", "task"))
		_ = wb.Publish(t.Context(), bus.NewMessage(bus.KindWorkerReady, "worker-a", "", nil))

		<-done
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if len(gotA) != 0 {
			t.Fatalf("worker-a should not receive its own broadcast or targeted msg to worker-b, got = %v", gotA)
		}
		if len(gotB) != 2 {
			t.Fatalf("worker-b expected 2 messages, got = %v", gotB)
		}
	})
}

func TestBridgeProcessorExchangesFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wb := bus.NewAsyncQueueBus()
		if err := wb.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = wb.Stop(context.Background()) }()

		received := make(chan string, 1)
		bridgeA := bus.NewBridgeProcessor("a", "b", wb)
		bridgeB := bus.NewBridgeProcessor("b", "", wb)
		sinkB := pipeline.FuncProcessor("SinkB", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				received <- tf.Text
			}
			return bp.PushFrame(ctx, f, dir)
		})

		pA := pipeline.New(bridgeA)
		pB := pipeline.New(bridgeB, sinkB)

		if err := pB.Start(t.Context()); err != nil {
			t.Fatalf("pB.Start: %v", err)
		}
		defer func() { _ = pB.Stop(context.Background()) }()

		if err := pA.Start(t.Context()); err != nil {
			t.Fatalf("pA.Start: %v", err)
		}
		defer func() { _ = pA.Stop(context.Background()) }()

		_ = pA.QueueFrame(t.Context(), frames.NewTextFrame("cross-worker"), pipeline.Downstream)

		got := <-received
		if got != "cross-worker" {
			t.Fatalf("got = %q, want = %q", got, "cross-worker")
		}
	})
}
