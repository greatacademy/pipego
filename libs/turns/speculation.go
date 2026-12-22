package turns

import (
	"context"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SpeculationOption configures bounded preemptive generation on SpeculationGate.
type SpeculationOption func(*SpeculationGate)

// WithMaxSpeechDuration skips speculative generation when user speech has lasted
// longer than d (default 10s when positive).
func WithMaxSpeechDuration(d time.Duration) SpeculationOption {
	return func(g *SpeculationGate) { g.maxSpeechDuration = d }
}

// WithMaxRetries limits speculative generation attempts per user turn (default 3 when positive).
func WithMaxRetries(n int) SpeculationOption {
	return func(g *SpeculationGate) { g.maxRetries = n }
}

// SpeculationGate buffers speculative LLM/TTS output triggered by an eager
// end-of-turn prediction. Calling Release flushes the buffered frames downstream
// once the turn is confirmed; receiving UserStartedSpeakingFrame or InterruptionFrame
// discards the speculative buffer cleanly.
type SpeculationGate struct {
	*pipeline.BaseProcessor

	mu                sync.Mutex
	speculating       bool
	buffered          []frames.Frame
	maxSpeechDuration time.Duration
	maxRetries        int
	retries           int
	turnStartedAt     time.Time
}

// NewSpeculationGate creates a SpeculationGate processor with optional bounds.
func NewSpeculationGate(opts ...SpeculationOption) *SpeculationGate {
	g := &SpeculationGate{}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	g.BaseProcessor = pipeline.NewBaseProcessor("SpeculationGate", g.handleFrame)
	return g
}

// BeginSpeculation enables buffering of downstream LLM/TTS frames until Release or cancel.
func (g *SpeculationGate) BeginSpeculation() {
	g.TryBeginSpeculation(time.Now())
}

// TryBeginSpeculation enables speculation if within configured MaxRetries and
// MaxSpeechDuration bounds, returning false if skipped.
func (g *SpeculationGate) TryBeginSpeculation(now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.maxRetries > 0 && g.retries >= g.maxRetries {
		return false
	}
	if g.turnStartedAt.IsZero() {
		g.turnStartedAt = now
	}
	if g.maxSpeechDuration > 0 && now.Sub(g.turnStartedAt) > g.maxSpeechDuration {
		return false
	}
	g.retries++
	g.speculating = true
	g.buffered = g.buffered[:0]
	return true
}

// Release confirms the speculative turn and flushes all buffered frames downstream.
func (g *SpeculationGate) Release(ctx context.Context) error {
	g.mu.Lock()
	g.speculating = false
	g.retries = 0
	g.turnStartedAt = time.Time{}
	pending := append([]frames.Frame(nil), g.buffered...)
	g.buffered = g.buffered[:0]
	g.mu.Unlock()

	for _, f := range pending {
		if err := g.PushFrame(ctx, f, pipeline.Downstream); err != nil {
			return err
		}
	}
	return nil
}

// Discard drops all buffered speculative frames without pushing them downstream.
func (g *SpeculationGate) Discard() {
	g.mu.Lock()
	g.speculating = false
	g.buffered = g.buffered[:0]
	g.mu.Unlock()
}

func (g *SpeculationGate) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return g.PushFrame(ctx, frame, dir)
	}
	switch frame.(type) {
	case *EagerUserTurnStoppedFrame:
		g.TryBeginSpeculation(time.Now())
		return g.PushFrame(ctx, frame, dir)
	case *frames.UserStartedSpeakingFrame:
		g.mu.Lock()
		if g.turnStartedAt.IsZero() {
			g.turnStartedAt = time.Now()
		}
		g.mu.Unlock()
		g.Discard()
		return g.PushFrame(ctx, frame, dir)
	case *frames.InterruptionFrame:
		g.Discard()
		return g.PushFrame(ctx, frame, dir)
	case *frames.UserStoppedSpeakingFrame:
		if err := g.Release(ctx); err != nil {
			return err
		}
		return g.PushFrame(ctx, frame, dir)
	case *frames.LLMFullResponseStartFrame, *frames.LLMTextFrame, *frames.LLMFullResponseEndFrame,
		*frames.TTSStartedFrame, *frames.TTSAudioRawFrame, *frames.TTSTextFrame, *frames.TTSStoppedFrame:
		g.mu.Lock()
		if g.speculating {
			g.buffered = append(g.buffered, frame)
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()
	}
	return g.PushFrame(ctx, frame, dir)
}
