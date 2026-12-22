package turns

import (
	"context"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SpeculationGate buffers speculative LLM/TTS output triggered by an eager
// end-of-turn prediction. Calling Release flushes the buffered frames downstream
// once the turn is confirmed; receiving UserStartedSpeakingFrame or InterruptionFrame
// discards the speculative buffer cleanly.
type SpeculationGate struct {
	*pipeline.BaseProcessor

	mu          sync.Mutex
	speculating bool
	buffered    []frames.Frame
}

// NewSpeculationGate creates a SpeculationGate processor.
func NewSpeculationGate() *SpeculationGate {
	g := &SpeculationGate{}
	g.BaseProcessor = pipeline.NewBaseProcessor("SpeculationGate", g.handleFrame)
	return g
}

// BeginSpeculation enables buffering of downstream LLM/TTS frames until Release or cancel.
func (g *SpeculationGate) BeginSpeculation() {
	g.mu.Lock()
	g.speculating = true
	g.buffered = g.buffered[:0]
	g.mu.Unlock()
}

// Release confirms the speculative turn and flushes all buffered frames downstream.
func (g *SpeculationGate) Release(ctx context.Context) error {
	g.mu.Lock()
	g.speculating = false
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
		g.BeginSpeculation()
		return g.PushFrame(ctx, frame, dir)
	case *frames.InterruptionFrame, *frames.UserStartedSpeakingFrame:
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
