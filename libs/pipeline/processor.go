package pipeline

import (
	"context"
	"fmt"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// Direction indicates the direction a frame travels through a pipeline.
type Direction int

const (
	// Downstream flows from pipeline input toward output (e.g., transport in -> STT -> LLM -> TTS -> transport out).
	Downstream Direction = iota
	// Upstream flows from pipeline output back toward input (e.g., errors, acknowledgments, interruptions).
	Upstream
)

// String returns the direction's human-readable name.
func (d Direction) String() string {
	switch d {
	case Downstream:
		return "downstream"
	case Upstream:
		return "upstream"
	default:
		return fmt.Sprintf("direction(%d)", int(d))
	}
}

// FrameEvent describes a frame observed at a processor boundary.
type FrameEvent struct {
	Processor string
	Frame     frames.Frame
	Direction Direction
}

// Observer monitors frame flow through a pipeline without modifying it.
type Observer interface {
	OnPushFrame(event FrameEvent)
	OnProcessFrame(event FrameEvent)
}

// Processor is the fundamental processing unit in a PipeGo pipeline.
type Processor interface {
	Name() string
	Link(next Processor)
	SetPrev(prev Processor)
	Next() Processor
	Prev() Processor
	SetObservers(observers []Observer)
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	QueueFrame(ctx context.Context, frame frames.Frame, dir Direction) error
	ProcessFrame(ctx context.Context, frame frames.Frame, dir Direction) error
	PushFrame(ctx context.Context, frame frames.Frame, dir Direction) error
}

type queuedItem struct {
	frame frames.Frame
	dir   Direction
}

// BaseProcessor provides priority queueing (SystemFrame ahead of Data/Control),
// atomic interruption draining of interruptible frames, turn-scoped cancellation,
// tracked background goroutines, and observer notifications.
//
// Custom processors embed *BaseProcessor and pass themselves as the handler to
// NewBaseProcessor (or call SetHandler).
type BaseProcessor struct {
	name string

	mu        sync.Mutex
	prev      Processor
	next      Processor
	observers []Observer
	handler   func(ctx context.Context, frame frames.Frame, dir Direction) error

	// Dual priority queues protected by qMu.
	qMu      sync.Mutex
	sysQ     []queuedItem
	dataQ    []queuedItem
	notifyCh chan struct{}
	closed   bool

	// Lifecycle & tracked goroutines.
	runCancel  context.CancelFunc
	loopDone   chan struct{}
	bgWG       sync.WaitGroup
	turnMu     sync.Mutex
	turnCtx    context.Context
	turnCancel context.CancelFunc
}

// NewBaseProcessor creates a BaseProcessor with the given name and optional
// frame handler. If handler is nil, frames are forwarded unchanged.
func NewBaseProcessor(name string, handler func(ctx context.Context, frame frames.Frame, dir Direction) error) *BaseProcessor {
	bp := &BaseProcessor{
		name:     name,
		handler:  handler,
		notifyCh: make(chan struct{}, 1),
	}
	return bp
}

// SetHandler sets the frame-processing callback invoked by the processor's loop.
func (p *BaseProcessor) SetHandler(fn func(ctx context.Context, frame frames.Frame, dir Direction) error) {
	p.mu.Lock()
	p.handler = fn
	p.mu.Unlock()
}

// Name returns the processor's name.
func (p *BaseProcessor) Name() string { return p.name }

// Link connects this processor's downstream output to next and sets next's upstream prev.
func (p *BaseProcessor) Link(next Processor) {
	p.mu.Lock()
	p.next = next
	p.mu.Unlock()
	if next != nil {
		next.SetPrev(p)
	}
}

// SetPrev sets the upstream neighbor of this processor.
func (p *BaseProcessor) SetPrev(prev Processor) {
	p.mu.Lock()
	p.prev = prev
	p.mu.Unlock()
}

// Next returns the downstream neighbor.
func (p *BaseProcessor) Next() Processor {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next
}

// Prev returns the upstream neighbor.
func (p *BaseProcessor) Prev() Processor {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.prev
}

// SetObservers attaches observers notified when frames are processed or pushed.
func (p *BaseProcessor) SetObservers(observers []Observer) {
	p.mu.Lock()
	p.observers = append([]Observer(nil), observers...)
	p.mu.Unlock()
}

// Start launches the processor's frame-processing loop.
func (p *BaseProcessor) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.loopDone != nil {
		p.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	p.runCancel = cancel
	p.loopDone = done
	p.mu.Unlock()

	p.qMu.Lock()
	p.closed = false
	p.qMu.Unlock()

	p.resetTurnContext(runCtx)

	go p.loop(runCtx, done)
	return nil
}

// Stop stops the processor's loop and waits for all tracked background goroutines.
func (p *BaseProcessor) Stop(_ context.Context) error {
	p.mu.Lock()
	cancel := p.runCancel
	done := p.loopDone
	p.runCancel = nil
	p.loopDone = nil
	p.mu.Unlock()

	p.qMu.Lock()
	p.closed = true
	p.qMu.Unlock()
	p.signal()

	if cancel != nil {
		cancel()
	}
	p.cancelTurnContext()
	if done != nil {
		<-done
	}
	p.bgWG.Wait()
	return nil
}

// QueueFrame enqueues a frame for asynchronous processing by this processor.
// SystemFrames jump ahead of DataFrames and ControlFrames. An InterruptionFrame
// immediately cancels turn-scoped background work and drains interruptible queued frames.
func (p *BaseProcessor) QueueFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if frame == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.qMu.Lock()
	if p.closed {
		p.qMu.Unlock()
		return context.Canceled
	}

	if _, isInterrupt := frame.(*frames.InterruptionFrame); isInterrupt {
		p.drainInterruptibleLocked()
	}

	item := queuedItem{frame: frame, dir: dir}
	if _, isSys := frame.(frames.SystemFrame); isSys {
		p.sysQ = append(p.sysQ, item)
	} else {
		p.dataQ = append(p.dataQ, item)
	}
	p.qMu.Unlock()

	if _, isInterrupt := frame.(*frames.InterruptionFrame); isInterrupt {
		p.cancelTurnContext()
	}

	p.signal()
	return nil
}

// ProcessFrame processes a single frame synchronously. By default it invokes the
// configured handler, or forwards the frame unchanged if no handler is set.
func (p *BaseProcessor) ProcessFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if _, isInterrupt := frame.(*frames.InterruptionFrame); isInterrupt {
		p.resetTurnContext(ctx)
	}

	p.notifyObserversProcess(frame, dir)

	p.mu.Lock()
	h := p.handler
	p.mu.Unlock()

	if h != nil {
		return h(ctx, frame, dir)
	}
	return p.PushFrame(ctx, frame, dir)
}

// PushFrame forwards frame to the next processor (Downstream) or previous processor (Upstream).
func (p *BaseProcessor) PushFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if frame == nil {
		return nil
	}
	p.notifyObserversPush(frame, dir)

	p.mu.Lock()
	var target Processor
	switch dir {
	case Downstream:
		target = p.next
	case Upstream:
		target = p.prev
	}
	p.mu.Unlock()

	if target == nil {
		return nil
	}
	return target.QueueFrame(ctx, frame, dir)
}

// BroadcastInterruption pushes an InterruptionFrame both downstream and upstream.
func (p *BaseProcessor) BroadcastInterruption(ctx context.Context) error {
	f := frames.NewInterruptionFrame()
	if err := p.PushFrame(ctx, f, Downstream); err != nil {
		return err
	}
	return p.PushFrame(ctx, f, Upstream)
}

// PushError emits an ErrorFrame upstream.
func (p *BaseProcessor) PushError(ctx context.Context, msg string, err error, fatal bool) error {
	ef := frames.NewErrorFrame(msg, err, fatal)
	ef.Processor = p.name
	return p.PushFrame(ctx, ef, Upstream)
}

// Go spawns a tracked background goroutine that is awaited during Stop.
func (p *BaseProcessor) Go(fn func()) {
	p.bgWG.Add(1)
	go func() {
		defer p.bgWG.Done()
		fn()
	}()
}

// GoTurn spawns a tracked background goroutine bound to the current turn context,
// which is automatically canceled if an InterruptionFrame arrives.
func (p *BaseProcessor) GoTurn(fn func(turnCtx context.Context)) {
	tctx := p.TurnContext()
	p.Go(func() {
		fn(tctx)
	})
}

// TurnContext returns the context for the current conversational turn.
// It is canceled on InterruptionFrame or processor Stop.
func (p *BaseProcessor) TurnContext() context.Context {
	p.turnMu.Lock()
	defer p.turnMu.Unlock()
	if p.turnCtx == nil {
		return context.Background()
	}
	return p.turnCtx
}

func (p *BaseProcessor) resetTurnContext(parent context.Context) {
	p.turnMu.Lock()
	if p.turnCancel != nil {
		p.turnCancel()
	}
	p.turnCtx, p.turnCancel = context.WithCancel(parent)
	p.turnMu.Unlock()
}

func (p *BaseProcessor) cancelTurnContext() {
	p.turnMu.Lock()
	if p.turnCancel != nil {
		p.turnCancel()
	}
	p.turnMu.Unlock()
}

func (p *BaseProcessor) drainInterruptibleLocked() {
	kept := p.dataQ[:0]
	for _, item := range p.dataQ {
		if !item.frame.Interruptible() {
			kept = append(kept, item)
		} else if af, ok := item.frame.(*frames.AudioRawFrame); ok {
			af.Release()
		}
	}
	p.dataQ = kept
}

func (p *BaseProcessor) signal() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

func (p *BaseProcessor) pop() (queuedItem, bool) {
	p.qMu.Lock()
	defer p.qMu.Unlock()

	if len(p.sysQ) > 0 {
		item := p.sysQ[0]
		p.sysQ = p.sysQ[1:]
		return item, true
	}
	if len(p.dataQ) > 0 {
		item := p.dataQ[0]
		p.dataQ = p.dataQ[1:]
		return item, true
	}
	return queuedItem{}, false
}

func (p *BaseProcessor) loop(ctx context.Context, done chan struct{}) {
	defer close(done)

	for {
		item, ok := p.pop()
		if ok {
			if err := p.ProcessFrame(ctx, item.frame, item.dir); err != nil && ctx.Err() == nil {
				_ = p.PushError(ctx, fmt.Sprintf("processor %s failed", p.name), err, false)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-p.notifyCh:
		}
	}
}

func (p *BaseProcessor) notifyObserversProcess(frame frames.Frame, dir Direction) {
	p.mu.Lock()
	obs := p.observers
	p.mu.Unlock()
	if len(obs) == 0 {
		return
	}
	ev := FrameEvent{Processor: p.name, Frame: frame, Direction: dir}
	for _, o := range obs {
		o.OnProcessFrame(ev)
	}
}

func (p *BaseProcessor) notifyObserversPush(frame frames.Frame, dir Direction) {
	p.mu.Lock()
	obs := p.observers
	p.mu.Unlock()
	if len(obs) == 0 {
		return
	}
	ev := FrameEvent{Processor: p.name, Frame: frame, Direction: dir}
	for _, o := range obs {
		o.OnPushFrame(ev)
	}
}

// FuncProcessor is a convenience constructor for building a Processor from a function.
func FuncProcessor(name string, fn func(ctx context.Context, p *BaseProcessor, frame frames.Frame, dir Direction) error) *BaseProcessor {
	bp := NewBaseProcessor(name, nil)
	bp.SetHandler(func(ctx context.Context, frame frames.Frame, dir Direction) error {
		return fn(ctx, bp, frame, dir)
	})
	return bp
}
