package pipeline

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// FrameFilter forwards only frames for which predicate returns true (SystemFrames
// and lifecycle End/Stop frames are always passed through to preserve pipeline invariants).
type FrameFilter struct {
	*BaseProcessor
	predicate func(frames.Frame) bool
}

// NewFrameFilter creates a FrameFilter with predicate.
func NewFrameFilter(name string, predicate func(frames.Frame) bool) *FrameFilter {
	f := &FrameFilter{predicate: predicate}
	f.BaseProcessor = NewBaseProcessor(name, f.handleFrame)
	return f
}

func (f *FrameFilter) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return f.PushFrame(ctx, frame, dir)
	}
	if _, isSys := frame.(frames.SystemFrame); isSys {
		return f.PushFrame(ctx, frame, dir)
	}
	switch frame.(type) {
	case *frames.EndFrame, *frames.StopFrame:
		return f.PushFrame(ctx, frame, dir)
	}
	if f.predicate == nil || f.predicate(frame) {
		return f.PushFrame(ctx, frame, dir)
	}
	return nil
}

// WakeCheckFilter gates TranscriptionFrames until one of the configured wake
// phrases is spoken, keeping the gate open for keepAwakeDuration after each match.
type WakeCheckFilter struct {
	*BaseProcessor
	phrases   []string
	keepAwake time.Duration

	mu        sync.Mutex
	awakeTill time.Time
}

// NewWakeCheckFilter creates a WakeCheckFilter matching any of phrases (case-insensitive).
func NewWakeCheckFilter(phrases []string, keepAwake time.Duration) *WakeCheckFilter {
	lower := make([]string, len(phrases))
	for i, p := range phrases {
		lower[i] = strings.ToLower(strings.TrimSpace(p))
	}
	if keepAwake <= 0 {
		keepAwake = 10 * time.Second
	}
	w := &WakeCheckFilter{phrases: lower, keepAwake: keepAwake}
	w.BaseProcessor = NewBaseProcessor("WakeCheckFilter", w.handleFrame)
	return w
}

func (w *WakeCheckFilter) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return w.PushFrame(ctx, frame, dir)
	}
	tf, ok := frame.(*frames.TranscriptionFrame)
	if !ok {
		return w.PushFrame(ctx, frame, dir)
	}

	now := time.Now()
	w.mu.Lock()
	awake := now.Before(w.awakeTill)
	w.mu.Unlock()

	lowerText := strings.ToLower(tf.Text)
	matched := false
	for _, phrase := range w.phrases {
		if phrase != "" && strings.Contains(lowerText, phrase) {
			matched = true
			break
		}
	}

	if matched || awake {
		w.mu.Lock()
		w.awakeTill = now.Add(w.keepAwake)
		w.mu.Unlock()
		return w.PushFrame(ctx, frame, dir)
	}
	return nil
}

// IdleFrameProcessor invokes onIdle when no frame arrives within timeout.
type IdleFrameProcessor struct {
	*BaseProcessor
	timeout time.Duration
	onIdle  func(ctx context.Context, p *BaseProcessor) error

	mu      sync.Mutex
	resetCh chan struct{}
	cancel  context.CancelFunc
}

// NewIdleFrameProcessor creates an IdleFrameProcessor with the given timeout and callback.
func NewIdleFrameProcessor(timeout time.Duration, onIdle func(ctx context.Context, p *BaseProcessor) error) *IdleFrameProcessor {
	ip := &IdleFrameProcessor{
		timeout: timeout,
		onIdle:  onIdle,
		resetCh: make(chan struct{}, 1),
	}
	ip.BaseProcessor = NewBaseProcessor("IdleFrameProcessor", ip.handleFrame)
	return ip
}

// Start starts the idle watchdog goroutine alongside the processor loop.
func (ip *IdleFrameProcessor) Start(ctx context.Context) error {
	if err := ip.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	wctx, cancel := context.WithCancel(ctx)
	ip.mu.Lock()
	ip.cancel = cancel
	ip.mu.Unlock()
	ip.Go(func() { ip.watch(wctx) })
	return nil
}

// Stop stops the watchdog and processor loop.
func (ip *IdleFrameProcessor) Stop(ctx context.Context) error {
	ip.mu.Lock()
	cancel := ip.cancel
	ip.cancel = nil
	ip.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return ip.BaseProcessor.Stop(ctx)
}

func (ip *IdleFrameProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	select {
	case ip.resetCh <- struct{}{}:
	default:
	}
	return ip.PushFrame(ctx, frame, dir)
}

func (ip *IdleFrameProcessor) watch(ctx context.Context) {
	if ip.timeout <= 0 {
		return
	}
	timer := time.NewTimer(ip.timeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ip.resetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(ip.timeout)
		case <-timer.C:
			if ip.onIdle != nil {
				_ = ip.onIdle(ctx, ip.BaseProcessor)
			}
			timer.Reset(ip.timeout)
		}
	}
}

// FrameLogger logs every frame passing through it using log/slog.
type FrameLogger struct {
	*BaseProcessor
	logger *slog.Logger
	prefix string
}

// NewFrameLogger creates a FrameLogger using logger (or slog.Default() if nil).
func NewFrameLogger(prefix string, logger *slog.Logger) *FrameLogger {
	if logger == nil {
		logger = slog.Default()
	}
	fl := &FrameLogger{logger: logger, prefix: prefix}
	fl.BaseProcessor = NewBaseProcessor("FrameLogger", fl.handleFrame)
	return fl
}

func (fl *FrameLogger) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	fl.logger.DebugContext(ctx, "frame", "prefix", fl.prefix, "dir", dir.String(), "frame", frame.Name())
	return fl.PushFrame(ctx, frame, dir)
}

// SwitchServiceFrame instructs a ServiceSwitcher to switch its active service by name.
type SwitchServiceFrame struct {
	frames.Base
	ServiceName string
}

// NewSwitchServiceFrame creates a SwitchServiceFrame targeting serviceName.
func NewSwitchServiceFrame(serviceName string) *SwitchServiceFrame {
	return &SwitchServiceFrame{
		Base:        frames.NewBase("SwitchServiceFrame", false),
		ServiceName: serviceName,
	}
}

// ServiceSwitcher dynamically routes frames to one active service processor out
// of a registered set, switching hot at runtime on SwitchServiceFrame or SwitchTo.
type ServiceSwitcher struct {
	*BaseProcessor
	mu        sync.RWMutex
	services  map[string]Processor
	active    string
	outBridge *BaseProcessor
}

type switcherFenceFrame struct {
	frames.Base
	done chan struct{}
}

// NewServiceSwitcher creates a ServiceSwitcher with the provided services; the
// first service is active initially.
func NewServiceSwitcher(services ...Processor) *ServiceSwitcher {
	ss := &ServiceSwitcher{
		services: make(map[string]Processor, len(services)),
	}
	ss.BaseProcessor = NewBaseProcessor("ServiceSwitcher", ss.handleFrame)
	var endMu sync.Mutex
	endCount := 0
	ss.outBridge = NewBaseProcessor("ServiceSwitcherOut", func(ctx context.Context, f frames.Frame, dir Direction) error {
		if dir == Downstream {
			if fence, isFence := f.(*switcherFenceFrame); isFence {
				close(fence.done)
				return nil
			}
			if _, isEnd := f.(*frames.EndFrame); isEnd {
				endMu.Lock()
				endCount++
				doneAll := endCount >= len(ss.services)
				endMu.Unlock()
				if !doneAll {
					return nil
				}
			}
			return ss.PushFrame(ctx, f, Downstream)
		}
		return ss.PushFrame(ctx, f, Upstream)
	})
	for i, svc := range services {
		ss.services[svc.Name()] = svc
		svc.Link(ss.outBridge)
		if i == 0 {
			ss.active = svc.Name()
		}
	}
	return ss
}

// Active returns the currently active service name.
func (ss *ServiceSwitcher) Active() string {
	ss.mu.RLock()
	defer ss.mu.RUnlock()
	return ss.active
}

// SwitchTo switches the active service to name if registered.
func (ss *ServiceSwitcher) SwitchTo(name string) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if _, ok := ss.services[name]; !ok {
		return false
	}
	ss.active = name
	return true
}

// Start starts all managed services and the output bridge.
func (ss *ServiceSwitcher) Start(ctx context.Context) error {
	if err := ss.outBridge.Start(ctx); err != nil {
		return err
	}
	for _, svc := range ss.services {
		if err := svc.Start(ctx); err != nil {
			return err
		}
	}
	return ss.BaseProcessor.Start(ctx)
}

// Stop stops all managed services and the output bridge.
func (ss *ServiceSwitcher) Stop(ctx context.Context) error {
	var firstErr error
	if err := ss.BaseProcessor.Stop(ctx); err != nil {
		firstErr = err
	}
	for _, svc := range ss.services {
		if err := svc.Stop(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := ss.outBridge.Stop(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (ss *ServiceSwitcher) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir == Upstream {
		return ss.PushFrame(ctx, frame, Upstream)
	}
	if sf, ok := frame.(*SwitchServiceFrame); ok {
		ss.mu.RLock()
		prev := ss.services[ss.active]
		prevName := ss.active
		ss.mu.RUnlock()
		if prev != nil && prevName != sf.ServiceName {
			fence := &switcherFenceFrame{
				Base: frames.NewBase("SwitcherFenceFrame", false),
				done: make(chan struct{}),
			}
			if err := prev.QueueFrame(ctx, fence, Downstream); err == nil {
				select {
				case <-fence.done:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		ss.SwitchTo(sf.ServiceName)
		return nil
	}
	// Broadcast lifecycle/system frames to all services so every service stays initialized.
	switch frame.(type) {
	case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame, *frames.InterruptionFrame:
		for _, svc := range ss.services {
			if err := svc.QueueFrame(ctx, frame, Downstream); err != nil {
				return err
			}
		}
		return nil
	}
	ss.mu.RLock()
	target := ss.services[ss.active]
	ss.mu.RUnlock()
	if target == nil {
		return ss.PushFrame(ctx, frame, dir)
	}
	return target.QueueFrame(ctx, frame, Downstream)
}
