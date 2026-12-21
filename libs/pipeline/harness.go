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
