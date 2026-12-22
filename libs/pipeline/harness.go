package pipeline

import (
	"context"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// TestResult holds frames captured at the boundaries of a test pipeline.
type TestResult struct {
	Downstream []frames.Frame
	Upstream   []frames.Frame
}

// Harness runs an interactive live pipeline for asynchronous/timed processor tests,
// allowing callers to Push frames incrementally and inspect Downstream/Upstream outputs.
type Harness struct {
	pipeline   *Pipeline
	mu         sync.Mutex
	downstream []frames.Frame
	upstream   []frames.Frame
}

// NewHarness starts processors wrapped with upstream/downstream taps and emits an initial StartFrame.
func NewHarness(ctx context.Context, processors ...Processor) (*Harness, error) {
	h := &Harness{}
	upstreamTap := FuncProcessor("HarnessUpstreamTap", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if dir == Upstream {
			h.mu.Lock()
			h.upstream = append(h.upstream, f)
			h.mu.Unlock()
		}
		return bp.PushFrame(ctx, f, dir)
	})
	downstreamTap := FuncProcessor("HarnessDownstreamTap", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if dir == Downstream {
			h.mu.Lock()
			h.downstream = append(h.downstream, f)
			h.mu.Unlock()
		}
		return bp.PushFrame(ctx, f, dir)
	})

	all := make([]Processor, 0, len(processors)+2)
	all = append(all, upstreamTap)
	all = append(all, processors...)
	all = append(all, downstreamTap)

	p := New(all...)
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	if err := p.QueueFrame(ctx, frames.NewStartFrame(), Downstream); err != nil {
		_ = p.Stop(context.Background())
		return nil, err
	}
	h.pipeline = p
	return h, nil
}

// Push enqueues frame into the running test harness pipeline in the Downstream direction.
func (h *Harness) Push(ctx context.Context, frame frames.Frame) error {
	return h.pipeline.QueueFrame(ctx, frame, Downstream)
}

// Downstream returns a snapshot of all frames that exited the downstream end of the harness.
func (h *Harness) Downstream() []frames.Frame {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]frames.Frame(nil), h.downstream...)
}

// Upstream returns a snapshot of all frames that exited the upstream end of the harness.
func (h *Harness) Upstream() []frames.Frame {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]frames.Frame(nil), h.upstream...)
}

// Close stops the running harness pipeline cleanly.
func (h *Harness) Close() error {
	if h.pipeline == nil {
		return nil
	}
	return h.pipeline.Stop(context.Background())
}

// RunTest sends inputFrames through processors, appends an EndFrame, and returns
// all frames that exited downstream and upstream.
func RunTest(ctx context.Context, processors []Processor, inputFrames ...frames.Frame) (*TestResult, error) {
	var mu sync.Mutex
	res := &TestResult{}

	upstreamTap := FuncProcessor("UpstreamTap", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if dir == Upstream {
			mu.Lock()
			res.Upstream = append(res.Upstream, f)
			mu.Unlock()
		}
		return bp.PushFrame(ctx, f, dir)
	})

	downstreamTap := FuncProcessor("DownstreamTap", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if dir == Downstream {
			mu.Lock()
			res.Downstream = append(res.Downstream, f)
			mu.Unlock()
		}
		return bp.PushFrame(ctx, f, dir)
	})

	all := make([]Processor, 0, len(processors)+2)
	all = append(all, upstreamTap)
	all = append(all, processors...)
	all = append(all, downstreamTap)

	p := New(all...)
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if err := p.QueueFrame(ctx, frames.NewStartFrame(), Downstream); err != nil {
		return nil, err
	}
	for _, f := range inputFrames {
		if err := p.QueueFrame(ctx, f, Downstream); err != nil {
			return nil, err
		}
	}
	if err := p.QueueFrame(ctx, frames.NewEndFrame(), Downstream); err != nil {
		return nil, err
	}

	select {
	case <-p.Done():
		return res, nil
	case <-ctx.Done():
		return res, ctx.Err()
	}
}
