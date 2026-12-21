package pipeline_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestLinearPipelineDownstreamAndUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		upper := pipeline.FuncProcessor("Upper", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok && dir == pipeline.Downstream {
				return bp.PushFrame(ctx, frames.NewTextFrame(strings.ToUpper(tf.Text)), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{upper}, frames.NewTextFrame("hello"))
		if err != nil {
			t.Fatalf("RunTest failed: %v", err)
		}

		var gotTexts []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.TextFrame); ok {
				gotTexts = append(gotTexts, tf.Text)
			}
		}
		if len(gotTexts) != 1 || gotTexts[0] != "HELLO" {
			t.Fatalf("got = %v, want = [HELLO]", gotTexts)
		}
	})
}

func TestInterruptionDrainsInterruptibleOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var mu sync.Mutex
		var seen []string

		slow := pipeline.FuncProcessor("Slow", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			switch tf := f.(type) {
			case *frames.TextFrame:
				if tf.Text == "first" {
					<-gate
				}
				mu.Lock()
				seen = append(seen, tf.Text)
				mu.Unlock()
			case *frames.InterruptionFrame:
				mu.Lock()
				seen = append(seen, "INTERRUPT")
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(slow)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		mustQueue := func(f frames.Frame) {
			if err := p.QueueFrame(t.Context(), f, pipeline.Downstream); err != nil {
				t.Fatalf("QueueFrame: %v", err)
			}
		}

		mustQueue(frames.NewStartFrame())
		mustQueue(frames.NewTextFrame("first"))
		// Wait until "first" is inside Slow and blocked on gate.
		synctest.Wait()

		mustQueue(frames.NewTextFrame("drop-me"))
		keep := frames.NewTextFrame("keep-me")
		keep.SetInterruptible(false)
		mustQueue(keep)
		mustQueue(frames.NewEndFrame())
		// Wait until frames are queued at Slow's input queue.
		synctest.Wait()

		// Now queue InterruptionFrame: should drop "drop-me", keep "keep-me" and EndFrame,
		// and jump ahead of "keep-me" in priority.
		mustQueue(frames.NewInterruptionFrame())
		synctest.Wait()

		close(gate)
		<-p.Done()

		mu.Lock()
		defer mu.Unlock()
		want := []string{"first", "INTERRUPT", "keep-me"}
		if len(seen) != len(want) {
			t.Fatalf("got = %v, want = %v", seen, want)
		}
		for i := range want {
			if seen[i] != want[i] {
				t.Fatalf("at %d: got = %v, want = %v", i, seen, want)
			}
		}
	})
}

func TestTurnContextCanceledOnInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		canceled := make(chan struct{})

		worker := pipeline.FuncProcessor("Worker", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if _, ok := f.(*frames.TextFrame); ok {
				bp.GoTurn(func(turnCtx context.Context) {
					close(started)
					<-turnCtx.Done()
					close(canceled)
				})
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(worker)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("go"), pipeline.Downstream)
		<-started

		_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
		<-canceled
	})
}

func TestParallelPipelineFanOutAndMerge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		branchA := pipeline.FuncProcessor("A", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				return bp.PushFrame(ctx, frames.NewTextFrame("A:"+tf.Text), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})
		branchB := pipeline.FuncProcessor("B", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				return bp.PushFrame(ctx, frames.NewTextFrame("B:"+tf.Text), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		pp := pipeline.NewParallel([]pipeline.Processor{branchA}, []pipeline.Processor{branchB})

		var mu sync.Mutex
		got := map[string]bool{}
		done := make(chan struct{})
		collector := pipeline.FuncProcessor("Collector", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				mu.Lock()
				got[tf.Text] = true
				if got["A:hi"] && got["B:hi"] {
					select {
					case <-done:
					default:
						close(done)
					}
				}
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(pp, collector)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("hi"), pipeline.Downstream)
		<-done
	})
}

type recordingObserver struct {
	mu        sync.Mutex
	processed int
	pushed    int
}

func (o *recordingObserver) OnProcessFrame(pipeline.FrameEvent) {
	o.mu.Lock()
	o.processed++
	o.mu.Unlock()
}

func (o *recordingObserver) OnPushFrame(pipeline.FrameEvent) {
	o.mu.Lock()
	o.pushed++
	o.mu.Unlock()
}

func TestObserversReceiveEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obs := &recordingObserver{}
		pass := pipeline.NewBaseProcessor("Pass", nil)
		p := pipeline.New(pass)
		p.SetObservers([]pipeline.Observer{obs})

		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("ping"), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		obs.mu.Lock()
		defer obs.mu.Unlock()
		if obs.processed == 0 || obs.pushed == 0 {
			t.Fatalf("expected observer events, got processed=%d pushed=%d", obs.processed, obs.pushed)
		}
	})
}
