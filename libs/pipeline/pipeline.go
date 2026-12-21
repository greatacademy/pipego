package pipeline

import (
	"context"
	"fmt"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// Pipeline chains a sequence of Processors linearly with bidirectional frame flow.
type Pipeline struct {
	*BaseProcessor

	processors []Processor
	source     *BaseProcessor
	sink       *BaseProcessor
	observers  []Observer

	mu      sync.Mutex
	started bool
	doneCh  chan struct{}
	errCh   chan error
}

// New creates a Pipeline chaining the provided processors in order.
func New(processors ...Processor) *Pipeline {
	p := &Pipeline{
		processors: append([]Processor(nil), processors...),
		doneCh:     make(chan struct{}),
		errCh:      make(chan error, 8),
	}
	p.BaseProcessor = NewBaseProcessor("Pipeline", nil)

	p.source = NewBaseProcessor("PipelineSource", func(ctx context.Context, frame frames.Frame, dir Direction) error {
		if dir == Upstream {
			if ef, ok := frame.(*frames.ErrorFrame); ok && ef.Fatal {
				select {
				case p.errCh <- fmt.Errorf("%s: %w", ef.Message, ef.Err):
				default:
				}
				p.markDone()
			}
			return p.PushFrame(ctx, frame, Upstream)
		}
		return p.source.PushFrame(ctx, frame, Downstream)
	})

	p.sink = NewBaseProcessor("PipelineSink", func(ctx context.Context, frame frames.Frame, dir Direction) error {
		if dir == Downstream {
			switch frame.(type) {
			case *frames.EndFrame, *frames.CancelFrame:
				defer p.markDone()
			}
			return p.PushFrame(ctx, frame, Downstream)
		}
		return p.sink.PushFrame(ctx, frame, Upstream)
	})

	p.linkAll()
	return p
}

func (p *Pipeline) linkAll() {
	chain := make([]Processor, 0, len(p.processors)+2)
	chain = append(chain, p.source)
	chain = append(chain, p.processors...)
	chain = append(chain, p.sink)

	for i := 0; i < len(chain)-1; i++ {
		chain[i].Link(chain[i+1])
	}
}

// SetObservers attaches observers to every processor in the pipeline.
func (p *Pipeline) SetObservers(observers []Observer) {
	p.mu.Lock()
	p.observers = append([]Observer(nil), observers...)
	p.mu.Unlock()

	p.source.SetObservers(observers)
	for _, proc := range p.processors {
		proc.SetObservers(observers)
	}
	p.sink.SetObservers(observers)
}

// Start starts all processors in the pipeline.
func (p *Pipeline) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	p.started = true
	p.mu.Unlock()

	if err := p.source.Start(ctx); err != nil {
		return err
	}
	for _, proc := range p.processors {
		if err := proc.Start(ctx); err != nil {
			return err
		}
	}
	return p.sink.Start(ctx)
}

// Stop stops all processors in reverse order.
func (p *Pipeline) Stop(ctx context.Context) error {
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	p.started = false
	p.mu.Unlock()

	var firstErr error
	if err := p.sink.Stop(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	for i := len(p.processors) - 1; i >= 0; i-- {
		if err := p.processors[i].Stop(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := p.source.Stop(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// QueueFrame injects a frame at the pipeline's source (Downstream) or sink (Upstream).
func (p *Pipeline) QueueFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir == Upstream {
		return p.sink.QueueFrame(ctx, frame, Upstream)
	}
	return p.source.QueueFrame(ctx, frame, Downstream)
}

// Done returns a channel closed when the pipeline completes (EndFrame, CancelFrame, or fatal error).
func (p *Pipeline) Done() <-chan struct{} {
	return p.doneCh
}

// Run starts the pipeline, queues startFrame (or a default StartFrame if nil),
// and blocks until the pipeline completes or ctx is canceled.
func (p *Pipeline) Run(ctx context.Context, startFrame *frames.StartFrame) error {
	if err := p.Start(ctx); err != nil {
		return err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if startFrame == nil {
		startFrame = frames.NewStartFrame()
	}
	if err := p.QueueFrame(ctx, startFrame, Downstream); err != nil {
		return err
	}

	select {
	case err := <-p.errCh:
		return err
	case <-p.doneCh:
		select {
		case err := <-p.errCh:
			return err
		default:
			return nil
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pipeline) markDone() {
	p.mu.Lock()
	select {
	case <-p.doneCh:
	default:
		close(p.doneCh)
	}
	p.mu.Unlock()
}

// ParallelPipeline fans out downstream frames to multiple sub-pipelines concurrently
// and merges their outputs into the downstream continuation.
type ParallelPipeline struct {
	*BaseProcessor
	branches []*Pipeline
}

// NewParallel creates a ParallelPipeline from one or more processor chains.
func NewParallel(chains ...[]Processor) *ParallelPipeline {
	pp := &ParallelPipeline{
		branches: make([]*Pipeline, len(chains)),
	}
	pp.BaseProcessor = NewBaseProcessor("ParallelPipeline", nil)

	// Merge sink forwards branch outputs to pp's downstream neighbor.
	mergeOut := NewBaseProcessor("ParallelMerge", func(ctx context.Context, frame frames.Frame, dir Direction) error {
		if dir == Downstream {
			return pp.PushFrame(ctx, frame, Downstream)
		}
		return nil
	})

	for i, chain := range chains {
		branch := New(chain...)
		branch.Link(mergeOut)
		pp.branches[i] = branch
	}

	pp.SetHandler(func(ctx context.Context, frame frames.Frame, dir Direction) error {
		if dir == Downstream {
			for _, b := range pp.branches {
				if err := b.QueueFrame(ctx, frame, Downstream); err != nil {
					return err
				}
			}
			return nil
		}
		return pp.PushFrame(ctx, frame, Upstream)
	})

	return pp
}

// SetObservers propagates observers to all branch pipelines.
func (pp *ParallelPipeline) SetObservers(observers []Observer) {
	pp.BaseProcessor.SetObservers(observers)
	for _, b := range pp.branches {
		b.SetObservers(observers)
	}
}

// Start starts the parallel router and all branches.
func (pp *ParallelPipeline) Start(ctx context.Context) error {
	for _, b := range pp.branches {
		if err := b.Start(ctx); err != nil {
			return err
		}
		if next := b.Next(); next != nil {
			if err := next.Start(ctx); err != nil {
				return err
			}
		}
	}
	return pp.BaseProcessor.Start(ctx)
}

// Stop stops the parallel router and all branches.
func (pp *ParallelPipeline) Stop(ctx context.Context) error {
	var firstErr error
	if err := pp.BaseProcessor.Stop(ctx); err != nil {
		firstErr = err
	}
	for _, b := range pp.branches {
		if err := b.Stop(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
		if next := b.Next(); next != nil {
			if err := next.Stop(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}
