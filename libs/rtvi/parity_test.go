package rtvi_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
)

// source: tests/test_rtvi_observer_speaker.py, tests/test_rtvi_observer_metrics.py
func TestRTVIObserverSpeakerLifecycleAndDeduplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var types []string
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			mu.Lock()
			types = append(types, m.Type)
			mu.Unlock()
		})

		// Multi-stage pipeline verifies frame deduplication across processors.
		p := pipeline.New(
			pipeline.NewBaseProcessor("Stage1", nil),
			pipeline.NewBaseProcessor("Stage2", nil),
		)
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewMetricsFrame(frames.MetricsData{Kind: frames.MetricsKindTTFB, Value: 0.05}), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		mu.Lock()
		defer mu.Unlock()
		for _, want := range []string{
			"user-started-speaking",
			"user-stopped-speaking",
			"bot-started-speaking",
			"bot-stopped-speaking",
			"metrics",
		} {
			count := 0
			for _, got := range types {
				if got == want {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("event %q count: got = %d, want = 1 (all=%v)", want, count, types)
			}
		}
		if !slices.Contains(types, "metrics") {
			t.Fatalf("expected metrics RTVI event")
		}
	})
}
