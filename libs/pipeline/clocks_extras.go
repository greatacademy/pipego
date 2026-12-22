package pipeline

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// Clock abstracts monotonic pipeline time and timers so processors and tests can
// share either wall-clock time or deterministic simulated time.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
	Elapsed() time.Duration
	After(d time.Duration) <-chan time.Time
	Reset()
}

// SystemClock implements Clock backed by the Go runtime monotonic clock.
type SystemClock struct {
	mu    sync.RWMutex
	start time.Time
}

// NewSystemClock creates a SystemClock anchored at the current time.
func NewSystemClock() *SystemClock {
	return &SystemClock{start: time.Now()}
}

// Now returns the current time.
func (c *SystemClock) Now() time.Time { return time.Now() }

// Since returns the elapsed duration since t.
func (c *SystemClock) Since(t time.Time) time.Duration { return time.Since(t) }

// Elapsed returns the duration since NewSystemClock or the last Reset.
func (c *SystemClock) Elapsed() time.Duration {
	c.mu.RLock()
	s := c.start
	c.mu.RUnlock()
	return time.Since(s)
}

// After waits for duration d and sends the current time on the returned channel.
func (c *SystemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// Reset resets the clock's origin to time.Now().
func (c *SystemClock) Reset() {
	c.mu.Lock()
	c.start = time.Now()
	c.mu.Unlock()
}

type simTimer struct {
	deadline time.Time
	ch       chan time.Time
}

// SimulatedClock is a deterministic, manually-advanced Clock for testing time-sensitive processors.
type SimulatedClock struct {
	mu     sync.Mutex
	origin time.Time
	now    time.Time
	timers []simTimer
}

// NewSimulatedClock creates a SimulatedClock starting at start (or 2026-01-01 UTC if zero).
func NewSimulatedClock(start time.Time) *SimulatedClock {
	if start.IsZero() {
		start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &SimulatedClock{origin: start, now: start}
}

// Now returns the current simulated time.
func (c *SimulatedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Since returns c.Now().Sub(t).
func (c *SimulatedClock) Since(t time.Time) time.Duration {
	return c.Now().Sub(t)
}

// Elapsed returns the simulated time elapsed since origin or last Reset.
func (c *SimulatedClock) Elapsed() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.Sub(c.origin)
}

// Reset resets the elapsed origin to the current simulated time.
func (c *SimulatedClock) Reset() {
	c.mu.Lock()
	c.origin = c.now
	c.mu.Unlock()
}

// After schedules a channel delivery once Advance moves past Now()+d.
func (c *SimulatedClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	if d <= 0 {
		ch <- c.now
		c.mu.Unlock()
		return ch
	}
	c.timers = append(c.timers, simTimer{deadline: c.now.Add(d), ch: ch})
	c.mu.Unlock()
	return ch
}

// Advance moves the simulated clock forward by d and fires all due timers in chronological order.
func (c *SimulatedClock) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	var due []simTimer
	remaining := c.timers[:0]
	for _, t := range c.timers {
		if !t.deadline.After(c.now) {
			due = append(due, t)
		} else {
			remaining = append(remaining, t)
		}
	}
	c.timers = remaining
	c.mu.Unlock()

	sort.Slice(due, func(i, j int) bool { return due[i].deadline.Before(due[j].deadline) })
	for _, t := range due {
		t.ch <- t.deadline
	}
}

// ProducerProcessor passes all frames through on its primary pipeline while tapping
// matching frames into buffered subscriber channels for one or more ConsumerProcessors.
type ProducerProcessor struct {
	*BaseProcessor
	predicate   func(frames.Frame) bool
	passthrough bool

	mu   sync.RWMutex
	subs []chan frames.Frame
}

// NewProducerProcessor creates a ProducerProcessor that taps frames matching predicate.
// When passthrough is true, matched frames continue downstream on the primary pipeline
// in addition to being dispatched to consumers; when false, matched frames are consumed exclusively by subscribers.
func NewProducerProcessor(name string, predicate func(frames.Frame) bool, passthrough bool) *ProducerProcessor {
	if name == "" {
		name = "ProducerProcessor"
	}
	pp := &ProducerProcessor{
		predicate:   predicate,
		passthrough: passthrough,
	}
	pp.BaseProcessor = NewBaseProcessor(name, pp.handleFrame)
	return pp
}

// Subscribe creates and registers a buffered frame channel receiving tapped frames.
func (pp *ProducerProcessor) Subscribe(bufSize int) <-chan frames.Frame {
	if bufSize <= 0 {
		bufSize = 64
	}
	ch := make(chan frames.Frame, bufSize)
	pp.mu.Lock()
	pp.subs = append(pp.subs, ch)
	pp.mu.Unlock()
	return ch
}

func (pp *ProducerProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir == Downstream && (pp.predicate == nil || pp.predicate(frame)) {
		pp.mu.RLock()
		subs := append([]chan frames.Frame(nil), pp.subs...)
		pp.mu.RUnlock()
		for _, ch := range subs {
			select {
			case ch <- frame:
			default:
			}
		}
		if !pp.passthrough {
			if _, isSys := frame.(frames.SystemFrame); !isSys {
				switch frame.(type) {
				case *frames.EndFrame, *frames.StopFrame:
				default:
					return nil
				}
			}
		}
	}
	return pp.PushFrame(ctx, frame, dir)
}

// ConsumerProcessor subscribes to a ProducerProcessor on a background goroutine,
// optionally transforms each tapped frame, and injects the resulting frames downstream.
type ConsumerProcessor struct {
	*BaseProcessor
	ch          <-chan frames.Frame
	transformer func(ctx context.Context, f frames.Frame) ([]frames.Frame, error)
	direction   Direction

	mu     sync.Mutex
	cancel context.CancelFunc
}

// NewConsumerProcessor creates a ConsumerProcessor attached to producer.
func NewConsumerProcessor(
	name string,
	producer *ProducerProcessor,
	direction Direction,
	transformer func(ctx context.Context, f frames.Frame) ([]frames.Frame, error),
) *ConsumerProcessor {
	if name == "" {
		name = "ConsumerProcessor"
	}
	var ch <-chan frames.Frame
	if producer != nil {
		ch = producer.Subscribe(64)
	}
	cp := &ConsumerProcessor{
		ch:          ch,
		transformer: transformer,
		direction:   direction,
	}
	cp.BaseProcessor = NewBaseProcessor(name, func(ctx context.Context, f frames.Frame, dir Direction) error {
		return cp.PushFrame(ctx, f, dir)
	})
	return cp
}

// Start launches the consumer loop alongside the base processor.
func (cp *ConsumerProcessor) Start(ctx context.Context) error {
	if err := cp.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	if cp.ch == nil {
		return nil
	}
	cctx, cancel := context.WithCancel(ctx)
	cp.mu.Lock()
	cp.cancel = cancel
	cp.mu.Unlock()
	cp.Go(func() { cp.consume(cctx) })
	return nil
}

// Stop terminates the consumer loop and base processor.
func (cp *ConsumerProcessor) Stop(ctx context.Context) error {
	cp.mu.Lock()
	cancel := cp.cancel
	cp.cancel = nil
	cp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return cp.BaseProcessor.Stop(ctx)
}

func (cp *ConsumerProcessor) consume(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case f, ok := <-cp.ch:
			if !ok || f == nil {
				return
			}
			out := []frames.Frame{f}
			if cp.transformer != nil {
				var err error
				out, err = cp.transformer(ctx, f)
				if err != nil {
					_ = cp.PushError(ctx, cp.Name(), err, false)
					continue
				}
			}
			for _, item := range out {
				if item != nil {
					_ = cp.PushFrame(ctx, item, cp.direction)
				}
			}
		}
	}
}

// TextTransformTarget selects which text-bearing frames TextTransformerProcessor mutates.
type TextTransformTarget int

const (
	// TransformTargetAllText transforms LLMTextFrame, TTSTextFrame, and TextFrame.
	TransformTargetAllText TextTransformTarget = iota
	// TransformTargetTTSText transforms only TTSTextFrame and TTSSpeakFrame.
	TransformTargetTTSText
	// TransformTargetTranscription transforms only TranscriptionFrame.
	TransformTargetTranscription
)

// TextTransformerProcessor applies a stateless or stateful text transformation
// function to downstream text frames in a pipeline.
type TextTransformerProcessor struct {
	*BaseProcessor
	target TextTransformTarget
	fn     func(ctx context.Context, text string) (string, error)
}

// NewTextTransformerProcessor creates a TextTransformerProcessor for target frames.
func NewTextTransformerProcessor(
	name string,
	target TextTransformTarget,
	fn func(ctx context.Context, text string) (string, error),
) *TextTransformerProcessor {
	if name == "" {
		name = "TextTransformerProcessor"
	}
	p := &TextTransformerProcessor{target: target, fn: fn}
	p.BaseProcessor = NewBaseProcessor(name, p.handleFrame)
	return p
}

func (p *TextTransformerProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream || p.fn == nil {
		return p.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.LLMTextFrame:
		if p.target == TransformTargetAllText {
			out, err := p.fn(ctx, f.Text)
			if err != nil {
				return err
			}
			return p.PushFrame(ctx, frames.NewLLMTextFrame(out), dir)
		}
	case *frames.TextFrame:
		if p.target == TransformTargetAllText {
			out, err := p.fn(ctx, f.Text)
			if err != nil {
				return err
			}
			return p.PushFrame(ctx, frames.NewTextFrame(out), dir)
		}
	case *frames.TTSTextFrame:
		if p.target == TransformTargetAllText || p.target == TransformTargetTTSText {
			out, err := p.fn(ctx, f.Text)
			if err != nil {
				return err
			}
			return p.PushFrame(ctx, frames.NewTTSTextFrame(out), dir)
		}
	case *frames.TTSSpeakFrame:
		if p.target == TransformTargetTTSText {
			out, err := p.fn(ctx, f.Text)
			if err != nil {
				return err
			}
			return p.PushFrame(ctx, frames.NewTTSSpeakFrame(out), dir)
		}
	case *frames.TranscriptionFrame:
		if p.target == TransformTargetTranscription {
			out, err := p.fn(ctx, f.Text)
			if err != nil {
				return err
			}
			return p.PushFrame(ctx, frames.NewTranscriptionFrame(out, f.UserID, f.Language), dir)
		}
	}
	return p.PushFrame(ctx, frame, dir)
}

// VideoInSampler throttles inbound InputImageRawFrames to at most maxFPS (or
// captures single frames on demand via CaptureNext) so high-rate camera tracks
// do not overwhelm multimodal Vision LLMs.
type VideoInSampler struct {
	*BaseProcessor
	clock       Clock
	minInterval time.Duration

	mu          sync.Mutex
	lastSample  time.Time
	captureNext bool
}

// NewVideoInSampler creates a VideoInSampler allowing up to maxFPS frames per second.
// If maxFPS <= 0, frames are passed only when CaptureNext() is called or UserImageRequestFrame arrives.
func NewVideoInSampler(maxFPS float64, clock Clock) *VideoInSampler {
	if clock == nil {
		clock = NewSystemClock()
	}
	var interval time.Duration
	if maxFPS > 0 {
		interval = time.Duration(float64(time.Second) / maxFPS)
	}
	v := &VideoInSampler{
		clock:       clock,
		minInterval: interval,
	}
	v.BaseProcessor = NewBaseProcessor("VideoInSampler", v.handleFrame)
	return v
}

// CaptureNext requests that the very next InputImageRawFrame be forwarded regardless of rate limit.
func (v *VideoInSampler) CaptureNext() {
	v.mu.Lock()
	v.captureNext = true
	v.mu.Unlock()
}

func (v *VideoInSampler) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return v.PushFrame(ctx, frame, dir)
	}
	switch frame.(type) {
	case *frames.UserImageRequestFrame:
		v.CaptureNext()
		return v.PushFrame(ctx, frame, dir)
	case *frames.InputImageRawFrame:
		now := v.clock.Now()
		v.mu.Lock()
		if v.captureNext {
			v.captureNext = false
			v.lastSample = now
			v.mu.Unlock()
			return v.PushFrame(ctx, frame, dir)
		}
		if v.minInterval <= 0 {
			v.mu.Unlock()
			return nil
		}
		if !v.lastSample.IsZero() && now.Sub(v.lastSample) < v.minInterval {
			v.mu.Unlock()
			return nil
		}
		v.lastSample = now
		v.mu.Unlock()
		return v.PushFrame(ctx, frame, dir)
	}
	return v.PushFrame(ctx, frame, dir)
}

// ServiceSwitcherRequestTracker coordinates hot service switches around in-flight
// start/end frame spans (such as LLMFullResponseStartFrame..LLMFullResponseEndFrame
// or TTSStartedFrame..TTSStoppedFrame), deferring SwitchServiceFrame until the active
// span completes or an InterruptionFrame resets it.
type ServiceSwitcherRequestTracker struct {
	*BaseProcessor
	isSpanStart func(frames.Frame) bool
	isSpanEnd   func(frames.Frame) bool

	mu            sync.Mutex
	inFlight      int
	pendingSwitch *SwitchServiceFrame
}

// NewServiceSwitcherRequestTracker creates a request tracker guarding a downstream ServiceSwitcher.
func NewServiceSwitcherRequestTracker(isSpanStart, isSpanEnd func(frames.Frame) bool) *ServiceSwitcherRequestTracker {
	if isSpanStart == nil {
		isSpanStart = func(f frames.Frame) bool {
			switch f.(type) {
			case *frames.LLMFullResponseStartFrame, *frames.TTSStartedFrame:
				return true
			}
			return false
		}
	}
	if isSpanEnd == nil {
		isSpanEnd = func(f frames.Frame) bool {
			switch f.(type) {
			case *frames.LLMFullResponseEndFrame, *frames.TTSStoppedFrame:
				return true
			}
			return false
		}
	}
	t := &ServiceSwitcherRequestTracker{
		isSpanStart: isSpanStart,
		isSpanEnd:   isSpanEnd,
	}
	t.BaseProcessor = NewBaseProcessor("ServiceSwitcherRequestTracker", t.handleFrame)
	return t
}

// InFlight returns the current number of active tracked request spans.
func (t *ServiceSwitcherRequestTracker) InFlight() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.inFlight
}

// ObserveResponse updates the span depth when downstream response frames emerge from ServiceSwitcher.
// Attach t.OutputGuard() immediately after ServiceSwitcher so spans close automatically.
func (t *ServiceSwitcherRequestTracker) OutputGuard() Processor {
	return FuncProcessor("ServiceSwitcherRequestTrackerOut", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if dir == Downstream && t.isSpanEnd(f) {
			if err := bp.PushFrame(ctx, f, dir); err != nil {
				return err
			}
			t.mu.Lock()
			if t.inFlight > 0 {
				t.inFlight--
			}
			var sw *SwitchServiceFrame
			if t.inFlight == 0 && t.pendingSwitch != nil {
				sw = t.pendingSwitch
				t.pendingSwitch = nil
			}
			t.mu.Unlock()
			if sw != nil {
				return t.PushFrame(ctx, sw, Downstream)
			}
			return nil
		}
		return bp.PushFrame(ctx, f, dir)
	})
}

func (t *ServiceSwitcherRequestTracker) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return t.PushFrame(ctx, frame, dir)
	}
	if _, isInterrupt := frame.(*frames.InterruptionFrame); isInterrupt {
		t.mu.Lock()
		t.inFlight = 0
		sw := t.pendingSwitch
		t.pendingSwitch = nil
		t.mu.Unlock()
		if err := t.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		if sw != nil {
			return t.PushFrame(ctx, sw, dir)
		}
		return nil
	}
	if sw, ok := frame.(*SwitchServiceFrame); ok {
		t.mu.Lock()
		if t.inFlight > 0 {
			t.pendingSwitch = sw
			t.mu.Unlock()
			return nil
		}
		t.mu.Unlock()
		return t.PushFrame(ctx, sw, dir)
	}
	if t.isSpanStart(frame) {
		t.mu.Lock()
		t.inFlight++
		t.mu.Unlock()
	} else if t.isSpanEnd(frame) {
		t.mu.Lock()
		if t.inFlight > 0 {
			t.inFlight--
		}
		var sw *SwitchServiceFrame
		if t.inFlight == 0 && t.pendingSwitch != nil {
			sw = t.pendingSwitch
			t.pendingSwitch = nil
		}
		t.mu.Unlock()
		if err := t.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		if sw != nil {
			return t.PushFrame(ctx, sw, dir)
		}
		return nil
	}
	return t.PushFrame(ctx, frame, dir)
}

// LLMWithBackend pairs a low-latency conversational front-end responder with a deep
// reasoning backend responder. When shouldDelegate returns true for a user turn,
// optional acknowledgment text is spoken immediately while backend generates the substantive answer.
type LLMWithBackend struct {
	*BaseProcessor
	shouldDelegate func(ctx context.Context, text string) bool
	ackPhrase      string
	fast           func(ctx context.Context, text string) (string, error)
	backend        func(ctx context.Context, text string) (string, error)
}

// NewLLMWithBackend creates an LLMWithBackend processor.
func NewLLMWithBackend(
	shouldDelegate func(ctx context.Context, text string) bool,
	ackPhrase string,
	fast func(ctx context.Context, text string) (string, error),
	backend func(ctx context.Context, text string) (string, error),
) *LLMWithBackend {
	p := &LLMWithBackend{
		shouldDelegate: shouldDelegate,
		ackPhrase:      ackPhrase,
		fast:           fast,
		backend:        backend,
	}
	p.BaseProcessor = NewBaseProcessor("LLMWithBackend", p.handleFrame)
	return p
}

func (p *LLMWithBackend) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return p.PushFrame(ctx, frame, dir)
	}
	tf, ok := frame.(*frames.TranscriptionFrame)
	if !ok {
		return p.PushFrame(ctx, frame, dir)
	}
	if err := p.PushFrame(ctx, frame, dir); err != nil {
		return err
	}
	delegate := p.shouldDelegate != nil && p.shouldDelegate(ctx, tf.Text)
	if delegate && p.backend != nil {
		if strings.TrimSpace(p.ackPhrase) != "" {
			if err := p.PushFrame(ctx, frames.NewTTSSpeakFrame(p.ackPhrase), Downstream); err != nil {
				return err
			}
		}
		reply, err := p.backend(ctx, tf.Text)
		if err != nil {
			return err
		}
		return p.emitLLMResponse(ctx, reply)
	}
	if p.fast != nil {
		reply, err := p.fast(ctx, tf.Text)
		if err != nil {
			return err
		}
		return p.emitLLMResponse(ctx, reply)
	}
	return nil
}

func (p *LLMWithBackend) emitLLMResponse(ctx context.Context, text string) error {
	if err := p.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), Downstream); err != nil {
		return err
	}
	if err := p.PushFrame(ctx, frames.NewLLMTextFrame(text), Downstream); err != nil {
		return err
	}
	return p.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), Downstream)
}

// PredictiveDelegation runs fast and deep responders concurrently in parallel
// while decide determines whether the turn requires the deep backend, immediately
// cancelling the unselected branch and emitting only the chosen response.
type PredictiveDelegation struct {
	*BaseProcessor
	decide  func(ctx context.Context, text string) (useBackend bool, err error)
	fast    func(ctx context.Context, text string) (string, error)
	backend func(ctx context.Context, text string) (string, error)
}

// NewPredictiveDelegation creates a PredictiveDelegation processor.
func NewPredictiveDelegation(
	decide func(ctx context.Context, text string) (useBackend bool, err error),
	fast func(ctx context.Context, text string) (string, error),
	backend func(ctx context.Context, text string) (string, error),
) *PredictiveDelegation {
	pd := &PredictiveDelegation{
		decide:  decide,
		fast:    fast,
		backend: backend,
	}
	pd.BaseProcessor = NewBaseProcessor("PredictiveDelegation", pd.handleFrame)
	return pd
}

func (pd *PredictiveDelegation) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return pd.PushFrame(ctx, frame, dir)
	}
	tf, ok := frame.(*frames.TranscriptionFrame)
	if !ok {
		return pd.PushFrame(ctx, frame, dir)
	}
	if err := pd.PushFrame(ctx, frame, dir); err != nil {
		return err
	}

	type branchOut struct {
		reply string
		err   error
	}
	fastCtx, cancelFast := context.WithCancel(ctx)
	backCtx, cancelBack := context.WithCancel(ctx)
	defer cancelFast()
	defer cancelBack()

	fastCh := make(chan branchOut, 1)
	backCh := make(chan branchOut, 1)

	go func() {
		if pd.fast == nil {
			fastCh <- branchOut{}
			return
		}
		r, err := pd.fast(fastCtx, tf.Text)
		fastCh <- branchOut{reply: r, err: err}
	}()
	go func() {
		if pd.backend == nil {
			backCh <- branchOut{}
			return
		}
		r, err := pd.backend(backCtx, tf.Text)
		backCh <- branchOut{reply: r, err: err}
	}()

	useBackend := false
	if pd.decide != nil {
		var err error
		useBackend, err = pd.decide(ctx, tf.Text)
		if err != nil {
			return err
		}
	}

	var chosen branchOut
	if useBackend {
		cancelFast()
		select {
		case chosen = <-backCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		cancelBack()
		select {
		case chosen = <-fastCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if chosen.err != nil {
		return chosen.err
	}
	if err := pd.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), Downstream); err != nil {
		return err
	}
	if err := pd.PushFrame(ctx, frames.NewLLMTextFrame(chosen.reply), Downstream); err != nil {
		return err
	}
	return pd.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), Downstream)
}

// GatedVoicemailDetector buffers outbound bot greeting frames until the answering
// party is classified as human or voicemail; on human it releases the buffered frames
// immediately, while on voicemail it discards live conversational replies and waits
// for the greeting end (UserStoppedSpeakingFrame) before invoking onVoicemailReady.
type GatedVoicemailDetector struct {
	*BaseProcessor
	classifier       func(text string) VoicemailClassification
	onHuman          func(ctx context.Context, text string) error
	onVoicemailReady func(ctx context.Context, bp *BaseProcessor, greetingText string) error

	mu              sync.Mutex
	classified      VoicemailClassification
	greetingText    string
	buffered        []frames.Frame
	userStoppedSeen bool
	firedVM         bool
}

// NewGatedVoicemailDetector creates a conversation-gating voicemail detector.
func NewGatedVoicemailDetector(
	classifier func(text string) VoicemailClassification,
	onHuman func(ctx context.Context, text string) error,
	onVoicemailReady func(ctx context.Context, bp *BaseProcessor, greetingText string) error,
) *GatedVoicemailDetector {
	if classifier == nil {
		classifier = DefaultVoicemailClassifier
	}
	g := &GatedVoicemailDetector{
		classifier:       classifier,
		onHuman:          onHuman,
		onVoicemailReady: onVoicemailReady,
		classified:       ClassificationUnknown,
	}
	g.BaseProcessor = NewBaseProcessor("GatedVoicemailDetector", g.handleFrame)
	return g
}

// Classification returns the detected call party state.
func (g *GatedVoicemailDetector) Classification() VoicemailClassification {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.classified
}

func (g *GatedVoicemailDetector) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return g.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.TranscriptionFrame:
		g.mu.Lock()
		prev := g.classified
		g.mu.Unlock()
		switch prev {
		case ClassificationUnknown:
			c := g.classifier(f.Text)
			if c != ClassificationUnknown {
				g.mu.Lock()
				g.classified = c
				g.greetingText = f.Text
				var release []frames.Frame
				if c == ClassificationHuman {
					release = append([]frames.Frame(nil), g.buffered...)
				}
				g.buffered = g.buffered[:0]
				g.mu.Unlock()

				if c == ClassificationHuman {
					if g.onHuman != nil {
						if err := g.onHuman(ctx, f.Text); err != nil {
							return err
						}
					}
					if err := g.PushFrame(ctx, frame, dir); err != nil {
						return err
					}
					for _, bf := range release {
						if err := g.PushFrame(ctx, bf, Downstream); err != nil {
							return err
						}
					}
					return nil
				}
				// Voicemail detected: if UserStoppedSpeakingFrame (SystemFrame) already arrived ahead of DataFrame, fire now.
				g.mu.Lock()
				fireNow := g.userStoppedSeen && !g.firedVM
				if fireNow {
					g.firedVM = true
				}
				greeting := g.greetingText
				g.mu.Unlock()
				if fireNow && g.onVoicemailReady != nil {
					return g.onVoicemailReady(ctx, g.BaseProcessor, greeting)
				}
				return nil
			}
		case ClassificationVoicemail:
			g.mu.Lock()
			g.greetingText = strings.TrimSpace(g.greetingText + " " + f.Text)
			g.mu.Unlock()
			return nil
		case ClassificationHuman:
		}
	case *frames.UserStoppedSpeakingFrame:
		g.mu.Lock()
		g.userStoppedSeen = true
		isVM := g.classified == ClassificationVoicemail && !g.firedVM
		if isVM {
			g.firedVM = true
		}
		greeting := g.greetingText
		g.mu.Unlock()
		if isVM && g.onVoicemailReady != nil {
			return g.onVoicemailReady(ctx, g.BaseProcessor, greeting)
		}
	case *frames.LLMFullResponseStartFrame, *frames.LLMTextFrame, *frames.LLMFullResponseEndFrame,
		*frames.TTSSpeakFrame, *frames.TTSTextFrame, *frames.TTSAudioRawFrame:
		g.mu.Lock()
		switch g.classified {
		case ClassificationUnknown:
			g.buffered = append(g.buffered, frame)
			g.mu.Unlock()
			return nil
		case ClassificationVoicemail:
			if !g.firedVM {
				g.mu.Unlock()
				return nil
			}
		case ClassificationHuman:
		}
		g.mu.Unlock()
	}
	return g.PushFrame(ctx, frame, dir)
}
