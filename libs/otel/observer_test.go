package otel_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	pipeotel "github.com/greatacademy/pipego/libs/otel"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestOTelObserverTracksFramesAndInterruptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obs, err := pipeotel.NewObserver(nil, nil)
		if err != nil {
			t.Fatalf("NewObserver: %v", err)
		}

		p := pipeline.New(pipeline.NewBaseProcessor("Pass", nil))
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewMetricsFrame(frames.MetricsData{
			Kind:      frames.MetricsKindTTFB,
			Processor: "OpenAILLMService",
			Model:     "gpt-4o-mini",
			Value:     0.12,
		}), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		pushed, interrupts := obs.Stats()
		if pushed == 0 || interrupts != 1 {
			t.Fatalf("got pushed=%d interrupts=%d, want pushed>0 interrupts=1", pushed, interrupts)
		}
	})
}
