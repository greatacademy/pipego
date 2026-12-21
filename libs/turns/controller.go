package turns

import (
	"context"
	"sync"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TurnPrediction is the output of a semantic end-of-turn analyzer (e.g., SmartTurn).
type TurnPrediction struct {
	Complete    bool
	Probability float64
}

// TurnAnalyzer inspects buffered user audio to decide whether a pause represents
// a completed conversational turn.
type TurnAnalyzer interface {
	AppendAudio(pcm []byte, sampleRate int)
	PredictEndOfTurn(ctx context.Context) (TurnPrediction, error)
	Reset()
}

// ControllerOption configures a TurnController.
type ControllerOption func(*TurnController)

// WithAllowInterruptions controls whether speech onset broadcasts an InterruptionFrame.
func WithAllowInterruptions(allow bool) ControllerOption {
	return func(c *TurnController) { c.allowInterruptions = allow }
}

// WithTurnAnalyzer attaches a semantic end-of-turn analyzer (such as SmartTurn).
func WithTurnAnalyzer(analyzer TurnAnalyzer) ControllerOption {
	return func(c *TurnController) { c.analyzer = analyzer }
}

// WithMuteStrategies attaches one or more MuteStrategies evaluated on incoming frames.
func WithMuteStrategies(strategies ...MuteStrategy) ControllerOption {
	return func(c *TurnController) { c.muteStrategies = append(c.muteStrategies, strategies...) }
}

// TurnController monitors InputAudioRawFrames using a VADController, optional
// MuteStrategies, and optional TurnAnalyzer, emitting UserStartedSpeakingFrame,
// InterruptionFrame, and UserStoppedSpeakingFrame.
type TurnController struct {
	*pipeline.BaseProcessor

	mu                 sync.Mutex
	vad                *audio.VADController
	analyzer           TurnAnalyzer
	muteStrategies     []MuteStrategy
	allowInterruptions bool
	userSpeaking       bool
}

// NewTurnController creates a TurnController backed by vad.
func NewTurnController(vad *audio.VADController, opts ...ControllerOption) *TurnController {
	tc := &TurnController{
		vad:                vad,
		allowInterruptions: true,
	}
	for _, opt := range opts {
		opt(tc)
	}
	tc.BaseProcessor = pipeline.NewBaseProcessor("TurnController", tc.handleFrame)
	return tc
}

func (tc *TurnController) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return tc.PushFrame(ctx, frame, dir)
	}

	// Evaluate mute strategies first so they observe lifecycle frames (e.g. BotStoppedSpeaking, FunctionCall).
	muted := false
	for _, ms := range tc.muteStrategies {
		if ms.ShouldMute(frame) {
			muted = true
		}
	}

	switch f := frame.(type) {
	case *frames.StartFrame:
		tc.mu.Lock()
		tc.allowInterruptions = f.AllowInterruptions
		tc.mu.Unlock()
	case *frames.InputAudioRawFrame:
		if muted {
			return nil
		}
		if err := tc.processAudio(ctx, f); err != nil {
			return err
		}
	}
	return tc.PushFrame(ctx, frame, dir)
}

func (tc *TurnController) processAudio(ctx context.Context, f *frames.InputAudioRawFrame) error {
	tc.mu.Lock()
	vad := tc.vad
	analyzer := tc.analyzer
	tc.mu.Unlock()

	if vad == nil {
		return nil
	}

	if analyzer != nil {
		analyzer.AppendAudio(f.Audio, f.SampleRate)
	}

	state, err := vad.Analyze(ctx, f.Audio, f.SampleRate)
	if err != nil {
		return err
	}

	tc.mu.Lock()
	wasSpeaking := tc.userSpeaking
	allowInterrupt := tc.allowInterruptions
	tc.mu.Unlock()

	if state == audio.VADStateSpeaking && !wasSpeaking {
		tc.mu.Lock()
		tc.userSpeaking = true
		tc.mu.Unlock()
		if allowInterrupt {
			if err := tc.BroadcastInterruption(ctx); err != nil {
				return err
			}
		}
		return tc.PushFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
	}

	if state == audio.VADStateQuiet && wasSpeaking {
		if analyzer != nil {
			pred, err := analyzer.PredictEndOfTurn(ctx)
			if err != nil {
				return err
			}
			if !pred.Complete {
				return nil
			}
			analyzer.Reset()
		}
		tc.mu.Lock()
		tc.userSpeaking = false
		tc.mu.Unlock()
		return tc.PushFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
	}

	return nil
}
