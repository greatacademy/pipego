package rtvi_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
)

func TestRTVIProcessorAndObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var readyCalled bool
		proc := rtvi.NewProcessor(func(_ context.Context) error {
			readyCalled = true
			return nil
		})

		var mu sync.Mutex
		var observed []string
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			mu.Lock()
			observed = append(observed, m.Type)
			mu.Unlock()
		})

		p := pipeline.New(proc)
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTransportMessageUrgentFrame(rtvi.NewMessage("client-ready", nil)), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTransportMessageFrame(rtvi.NewMessage("send-text", map[string]any{"content": "hello"})), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		if !readyCalled {
			t.Fatalf("expected onClientReady callback to fire")
		}

		mu.Lock()
		defer mu.Unlock()
		found := false
		for _, typ := range observed {
			if typ == "user-transcription" {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected user-transcription RTVI event, got = %v", observed)
		}
	})
}
