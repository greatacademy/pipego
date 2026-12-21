package pipeline_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_frame_queue.py
func TestSystemFramesBypassQueuedDataFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var mu sync.Mutex
		var order []string

		proc := pipeline.FuncProcessor("Gate", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			switch v := f.(type) {
			case *frames.TextFrame:
				if v.Text == "block" {
					<-gate
				}
				mu.Lock()
				order = append(order, v.Text)
				mu.Unlock()
			case *frames.UserStartedSpeakingFrame:
				mu.Lock()
				order = append(order, "SYSTEM_SPEAKING")
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(proc)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("block"), pipeline.Downstream)
		synctest.Wait()

		// Queue data frames first, then a SystemFrame; SystemFrame must run before data-1/data-2.
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("data-1"), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("data-2"), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		synctest.Wait()

		close(gate)
		<-p.Done()

		mu.Lock()
		defer mu.Unlock()
		want := []string{"block", "SYSTEM_SPEAKING", "data-1", "data-2"}
		if len(order) != len(want) {
			t.Fatalf("got = %v, want = %v", order, want)
		}
		for i := range want {
			if order[i] != want[i] {
				t.Fatalf("at %d: got = %v, want = %v", i, order, want)
			}
		}
	})
}

// source: tests/test_frame_processor.py
func TestNonFatalErrorPropagatesUpstreamWithoutStoppingPipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		flaky := pipeline.FuncProcessor("Flaky", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok && tf.Text == "bad" {
				return errors.New("transient failure")
			}
			return bp.PushFrame(ctx, f, dir)
		})

		res, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{flaky},
			frames.NewTextFrame("bad"),
			frames.NewTextFrame("good"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}

		var gotErr bool
		for _, f := range res.Upstream {
			if ef, ok := f.(*frames.ErrorFrame); ok && !ef.Fatal {
				gotErr = true
			}
		}
		if !gotErr {
			t.Fatalf("expected non-fatal ErrorFrame upstream")
		}

		var gotGood bool
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.TextFrame); ok && tf.Text == "good" {
				gotGood = true
			}
		}
		if !gotGood {
			t.Fatalf("expected subsequent frame 'good' to continue downstream after non-fatal error")
		}
	})
}
