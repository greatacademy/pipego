package turns

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// PlaybackPauser is implemented by BaseOutputTransport to support false-interruption
// pause and seamless resume without discarding buffered bot speech.
type PlaybackPauser interface {
	PausePlayback()
	ResumePlayback()
	IsBotSpeaking() bool
}

// InterruptionOptions configures LiveKit-Agents-inspired interruption handling:
// false-interruption pause/resume and backchannel suppression windows.
type InterruptionOptions struct {
	// ResumeFalseInterruption pauses bot audio on tentative user speech instead of
	// immediately discarding it; if silence returns within FalseInterruptionTimeout
	// without substantive speech, bot playback resumes seamlessly.
	ResumeFalseInterruption bool
	// FalseInterruptionTimeout is how long tentative speech may stay silent before
	// being classified as a false interruption (default 2s).
	FalseInterruptionTimeout time.Duration
	// BackchannelBoundaryStart suppresses overlapping backchannels within this
	// duration after BotStartedSpeakingFrame (default 1s).
	BackchannelBoundaryStart time.Duration
	// BackchannelBoundaryEnd suppresses overlapping backchannels within this
	// duration before BotStoppedSpeakingFrame (default 1s).
	BackchannelBoundaryEnd time.Duration
	// MinWords requires at least this many transcribed words to confirm a real
	// interruption when ResumeFalseInterruption is active (default 1).
	MinWords int
}

// DefaultInterruptionOptions returns recommended interruption defaults matching
// LiveKit Agents v1.9.6.
func DefaultInterruptionOptions() InterruptionOptions {
	return InterruptionOptions{
		ResumeFalseInterruption:  true,
		FalseInterruptionTimeout: 2 * time.Second,
		BackchannelBoundaryStart: 1 * time.Second,
		BackchannelBoundaryEnd:   1 * time.Second,
		MinWords:                 1,
	}
}

// FalseInterruptionGuard coordinates tentative playback pausing, backchannel
// boundary suppression, and automatic resume when a tentative interruption turns
// out to be brief noise or a backchannel ("uh-huh", "yeah").
type FalseInterruptionGuard struct {
	*pipeline.BaseProcessor
	opts   InterruptionOptions
	pauser PlaybackPauser

	mu                 sync.Mutex
	botSpeaking        bool
	botStartedAt       time.Time
	botStoppedAt       time.Time
	tentative          bool
	tentativeWords     int
	resumeTimer        *time.Timer
	onFalseResume      func()
	onConfirmInterrupt func()
}

// NewFalseInterruptionGuard creates a FalseInterruptionGuard processor.
func NewFalseInterruptionGuard(
	opts InterruptionOptions,
	pauser PlaybackPauser,
	onFalseResume func(),
	onConfirmInterrupt func(),
) *FalseInterruptionGuard {
	if opts.FalseInterruptionTimeout <= 0 {
		opts.FalseInterruptionTimeout = 2 * time.Second
	}
	if opts.MinWords <= 0 {
		opts.MinWords = 1
	}
	g := &FalseInterruptionGuard{
		opts:               opts,
		pauser:             pauser,
		onFalseResume:      onFalseResume,
		onConfirmInterrupt: onConfirmInterrupt,
	}
	g.BaseProcessor = pipeline.NewBaseProcessor("FalseInterruptionGuard", g.handleFrame)
	return g
}

// IsInBackchannelBoundary reports whether now falls inside the configured start/end
// backchannel suppression windows around the current or most recent bot turn.
func (g *FalseInterruptionGuard) IsInBackchannelBoundary(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.botSpeaking && g.opts.BackchannelBoundaryStart > 0 && !g.botStartedAt.IsZero() {
		if now.Sub(g.botStartedAt) <= g.opts.BackchannelBoundaryStart {
			return true
		}
	}
	if !g.botSpeaking && g.opts.BackchannelBoundaryEnd > 0 && !g.botStoppedAt.IsZero() {
		if now.Sub(g.botStoppedAt) <= g.opts.BackchannelBoundaryEnd {
			return true
		}
	}
	return false
}

// OnTentativeSpeech pauses bot playback while the bot is speaking and starts the
// FalseInterruptionTimeout timer. Returns true if playback was paused tentatively.
func (g *FalseInterruptionGuard) OnTentativeSpeech() bool {
	g.mu.Lock()
	if !g.opts.ResumeFalseInterruption || g.pauser == nil || !g.pauser.IsBotSpeaking() {
		g.mu.Unlock()
		return false
	}
	g.tentative = true
	g.tentativeWords = 0
	if g.resumeTimer != nil {
		g.resumeTimer.Stop()
	}
	timeout := g.opts.FalseInterruptionTimeout
	g.resumeTimer = time.AfterFunc(timeout, g.handleFalseTimeout)
	g.mu.Unlock()

	g.pauser.PausePlayback()
	return true
}

func (g *FalseInterruptionGuard) handleFalseTimeout() {
	g.mu.Lock()
	if !g.tentative {
		g.mu.Unlock()
		return
	}
	g.tentative = false
	g.resumeTimer = nil
	pauser := g.pauser
	cb := g.onFalseResume
	g.mu.Unlock()

	if pauser != nil {
		pauser.ResumePlayback()
	}
	if cb != nil {
		cb()
	}
}

func (g *FalseInterruptionGuard) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return g.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.BotStartedSpeakingFrame:
		g.mu.Lock()
		g.botSpeaking = true
		g.botStartedAt = time.Now()
		g.mu.Unlock()
	case *frames.BotStoppedSpeakingFrame:
		g.mu.Lock()
		g.botSpeaking = false
		g.botStoppedAt = time.Now()
		g.mu.Unlock()
	case *frames.UserStartedSpeakingFrame:
		if g.OnTentativeSpeech() {
			return nil // hold UserStartedSpeaking until substantive speech confirms interruption
		}
	case *frames.TranscriptionFrame:
		if g.confirmFromTranscript(ctx, f.Text) {
			return g.PushFrame(ctx, frame, dir)
		}
	case *frames.InterimTranscriptionFrame:
		if g.confirmFromTranscript(ctx, f.Text) {
			return g.PushFrame(ctx, frame, dir)
		}
	case *frames.EndFrame, *frames.CancelFrame:
		g.mu.Lock()
		if g.resumeTimer != nil {
			g.resumeTimer.Stop()
			g.resumeTimer = nil
		}
		g.tentative = false
		g.mu.Unlock()
	}
	return g.PushFrame(ctx, frame, dir)
}

func (g *FalseInterruptionGuard) confirmFromTranscript(ctx context.Context, text string) bool {
	words := len(strings.Fields(text))
	if words == 0 {
		return false
	}
	g.mu.Lock()
	if !g.tentative {
		g.mu.Unlock()
		return false
	}
	// Suppress brief 1-word backchannels inside configured boundary window.
	if words <= 1 && isCommonBackchannel(text) && g.inBackchannelLocked(time.Now()) {
		g.mu.Unlock()
		return false
	}
	g.tentativeWords += words
	if g.tentativeWords < g.opts.MinWords {
		g.mu.Unlock()
		return false
	}
	g.tentative = false
	if g.resumeTimer != nil {
		g.resumeTimer.Stop()
		g.resumeTimer = nil
	}
	cb := g.onConfirmInterrupt
	g.mu.Unlock()

	_ = g.BroadcastInterruption(ctx)
	_ = g.PushFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
	if cb != nil {
		cb()
	}
	return true
}

func (g *FalseInterruptionGuard) inBackchannelLocked(now time.Time) bool {
	if g.botSpeaking && g.opts.BackchannelBoundaryStart > 0 && !g.botStartedAt.IsZero() {
		if now.Sub(g.botStartedAt) <= g.opts.BackchannelBoundaryStart {
			return true
		}
	}
	if !g.botSpeaking && g.opts.BackchannelBoundaryEnd > 0 && !g.botStoppedAt.IsZero() {
		if now.Sub(g.botStoppedAt) <= g.opts.BackchannelBoundaryEnd {
			return true
		}
	}
	return false
}

func isCommonBackchannel(s string) bool {
	norm := strings.ToLower(strings.Trim(strings.TrimSpace(s), ".,!?"))
	switch norm {
	case "uh-huh", "uh", "um", "yeah", "yep", "yes", "ok", "okay", "right", "mhm", "mm-hmm", "嗯", "好的", "是的":
		return true
	default:
		return false
	}
}

// DynamicEndpointing modulates silence wait delay between MinDelay and MaxDelay
// using an exponential moving average (EMA) combined with end-of-turn probability
// (inspired by LiveKit Agents' dynamic EndpointingOptions).
type DynamicEndpointing struct {
	MinDelay time.Duration
	MaxDelay time.Duration
	Alpha    float64 // EMA smoothing factor in (0, 1], default 0.9

	mu          sync.Mutex
	initialized bool
	emaProb     float64
}

// NewDynamicEndpointing creates a DynamicEndpointing calculator.
func NewDynamicEndpointing(minDelay, maxDelay time.Duration, alpha float64) *DynamicEndpointing {
	if minDelay <= 0 {
		minDelay = 300 * time.Millisecond
	}
	if maxDelay < minDelay {
		maxDelay = 2500 * time.Millisecond
	}
	if alpha <= 0 || alpha > 1 {
		alpha = 0.9
	}
	return &DynamicEndpointing{
		MinDelay: minDelay,
		MaxDelay: maxDelay,
		Alpha:    alpha,
	}
}

// ObserveProbability updates the EMA with an end-of-turn probability in [0, 1]
// and returns the recommended endpointing silence delay.
// Higher completion probability yields a shorter delay near MinDelay; lower
// probability yields a longer delay toward MaxDelay.
func (d *DynamicEndpointing) ObserveProbability(prob float64) time.Duration {
	if prob < 0 {
		prob = 0
	}
	if prob > 1 {
		prob = 1
	}
	d.mu.Lock()
	if !d.initialized {
		d.emaProb = prob
		d.initialized = true
	} else {
		d.emaProb = d.Alpha*d.emaProb + (1-d.Alpha)*prob
	}
	p := d.emaProb
	d.mu.Unlock()

	span := d.MaxDelay - d.MinDelay
	return d.MinDelay + time.Duration(float64(span)*(1.0-p))
}

// Reset clears the EMA history.
func (d *DynamicEndpointing) Reset() {
	d.mu.Lock()
	d.initialized = false
	d.emaProb = 0
	d.mu.Unlock()
}

// UserTurnLimitStrategy tracks accumulated user words and wall-clock duration
// across consecutive user turns until the bot enters the speaking state, firing
// onLimit when MaxWords or MaxDuration is exceeded (preventing runaway monologues).
type UserTurnLimitStrategy struct {
	MaxWords    int
	MaxDuration time.Duration

	mu          sync.Mutex
	words       int
	windowStart time.Time
}

// NewUserTurnLimitStrategy creates a UserTurnLimitStrategy.
func NewUserTurnLimitStrategy(maxWords int, maxDuration time.Duration) *UserTurnLimitStrategy {
	return &UserTurnLimitStrategy{
		MaxWords:    maxWords,
		MaxDuration: maxDuration,
	}
}

// Observe updates accumulation state for frame and returns true if the user turn
// limit has been exceeded. Counters reset only when BotStartedSpeakingFrame arrives.
func (u *UserTurnLimitStrategy) Observe(frame frames.Frame, now time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()

	switch f := frame.(type) {
	case *frames.BotStartedSpeakingFrame:
		u.words = 0
		u.windowStart = time.Time{}
		return false
	case *frames.UserStartedSpeakingFrame:
		if u.windowStart.IsZero() {
			u.windowStart = now
		}
	case *frames.TranscriptionFrame:
		if u.windowStart.IsZero() {
			u.windowStart = now
		}
		u.words += len(strings.Fields(f.Text))
	}

	if u.MaxWords > 0 && u.words >= u.MaxWords {
		return true
	}
	if u.MaxDuration > 0 && !u.windowStart.IsZero() && now.Sub(u.windowStart) >= u.MaxDuration {
		return true
	}
	return false
}
