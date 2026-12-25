package turns

import (
	"context"
	"sync"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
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

// TurnStartStrategy evaluates incoming frames to decide whether a new user turn
// should begin and whether it should broadcast an InterruptionFrame.
type TurnStartStrategy interface {
	ShouldStartTurn(frame frames.Frame) (start bool, interrupt bool)
	Reset()
}

// TurnStopDecision describes the decision returned by a TurnStopStrategy.
type TurnStopDecision struct {
	// Eager requests speculative downstream execution via SpeculationGate while
	// keeping the user turn open for potential continuation.
	Eager bool
	// Stop confirms the end of the user turn and emits UserStoppedSpeakingFrame.
	Stop bool
}

// TurnStopStrategy evaluates incoming frames and VAD transitions to decide whether
// the active user turn has completed (or reached an eager speculative boundary).
type TurnStopStrategy interface {
	ObserveFrame(frame frames.Frame)
	EvaluateOnSilence(ctx context.Context, vadState audio.VADState) (TurnStopDecision, error)
	EvaluateOnFrame(ctx context.Context, frame frames.Frame) (TurnStopDecision, error)
	Reset()
}

// EagerUserTurnStoppedFrame signals downstream aggregators/LLM that an eager
// end-of-turn threshold was crossed while SpeculationGate holds speculative output.
type EagerUserTurnStoppedFrame struct {
	frames.Base
}

// NewEagerUserTurnStoppedFrame creates an EagerUserTurnStoppedFrame.
func NewEagerUserTurnStoppedFrame() *EagerUserTurnStoppedFrame {
	return &EagerUserTurnStoppedFrame{
		Base: frames.NewBase("EagerUserTurnStoppedFrame", true),
	}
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

// WithStartStrategies attaches custom TurnStartStrategies evaluated alongside or in place of VAD.
func WithStartStrategies(strategies ...TurnStartStrategy) ControllerOption {
	return func(c *TurnController) { c.startStrategies = append(c.startStrategies, strategies...) }
}

// WithStopStrategies attaches custom TurnStopStrategies (e.g. Eager, Classifier, LLM, External).
func WithStopStrategies(strategies ...TurnStopStrategy) ControllerOption {
	return func(c *TurnController) { c.stopStrategies = append(c.stopStrategies, strategies...) }
}

// WithSpeculationGate links a SpeculationGate so eager stop predictions automatically
// begin speculation, discard on resumed speech, and release on confirmed turn end.
func WithSpeculationGate(gate *SpeculationGate) ControllerOption {
	return func(c *TurnController) { c.speculationGate = gate }
}

// TurnController monitors InputAudioRawFrames and conversational frames using a
// VADController, MuteStrategies, TurnStartStrategies, TurnStopStrategies, optional
// TurnAnalyzer, and optional SpeculationGate.
type TurnController struct {
	*pipeline.BaseProcessor

	mu                 sync.Mutex
	vad                *audio.VADController
	analyzer           TurnAnalyzer
	muteStrategies     []MuteStrategy
	startStrategies    []TurnStartStrategy
	stopStrategies     []TurnStopStrategy
	speculationGate    *SpeculationGate
	allowInterruptions bool
	userSpeaking       bool
	botSpeaking        bool
	eagerEmitted       bool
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
	// Track bot speaking state regardless of direction because OutputTransport
	// emits BotStartedSpeakingFrame / BotStoppedSpeakingFrame both upstream and downstream.
	switch frame.(type) {
	case *frames.BotStartedSpeakingFrame:
		tc.mu.Lock()
		tc.botSpeaking = true
		tc.mu.Unlock()
	case *frames.BotStoppedSpeakingFrame, *frames.InterruptionFrame:
		tc.mu.Lock()
		tc.botSpeaking = false
		tc.mu.Unlock()
	}

	if dir != pipeline.Downstream {
		for _, ms := range tc.muteStrategies {
			_ = ms.ShouldMute(frame)
		}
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
	case *frames.VADParamsUpdateFrame:
		tc.applyVADUpdate(f)
		return tc.PushFrame(ctx, frame, dir)
	case *frames.InputAudioRawFrame:
		if muted {
			return nil
		}
		for _, ss := range tc.stopStrategies {
			ss.ObserveFrame(f)
		}
		if err := tc.processAudio(ctx, f); err != nil {
			return err
		}
		return tc.PushFrame(ctx, frame, dir)
	}

	if !muted {
		if err := tc.evaluateNonAudioStrategies(ctx, frame); err != nil {
			return err
		}
	}

	return tc.PushFrame(ctx, frame, dir)
}

func (tc *TurnController) applyVADUpdate(f *frames.VADParamsUpdateFrame) {
	tc.mu.Lock()
	vad := tc.vad
	tc.mu.Unlock()
	if vad == nil || f == nil {
		return
	}
	p := vad.Params()
	if f.Confidence != nil {
		p.Confidence = *f.Confidence
	}
	if f.StartSecs != nil {
		p.StartSecs = *f.StartSecs
	}
	if f.StopSecs != nil {
		p.StopSecs = *f.StopSecs
	}
	if f.MinVolume != nil {
		p.MinVolume = *f.MinVolume
	}
	vad.SetParams(p)
}

func (tc *TurnController) evaluateNonAudioStrategies(ctx context.Context, frame frames.Frame) error {
	for _, ss := range tc.stopStrategies {
		ss.ObserveFrame(frame)
	}

	tc.mu.Lock()
	wasSpeaking := tc.userSpeaking
	allowInterrupt := tc.allowInterruptions
	tc.mu.Unlock()

	if !wasSpeaking {
		for _, st := range tc.startStrategies {
			start, interrupt := st.ShouldStartTurn(frame)
			if start {
				if err := tc.beginTurn(ctx, allowInterrupt && interrupt); err != nil {
					return err
				}
				wasSpeaking = true
				break
			}
		}
	}

	if wasSpeaking && len(tc.stopStrategies) > 0 {
		for _, ss := range tc.stopStrategies {
			dec, err := ss.EvaluateOnFrame(ctx, frame)
			if err != nil {
				return err
			}
			if dec.Stop {
				return tc.completeTurn(ctx)
			}
			if dec.Eager {
				if err := tc.emitEager(ctx); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (tc *TurnController) beginTurn(ctx context.Context, interrupt bool) error {
	tc.mu.Lock()
	tc.userSpeaking = true
	tc.eagerEmitted = false
	if interrupt {
		tc.botSpeaking = false
	}
	gate := tc.speculationGate
	tc.mu.Unlock()

	if gate != nil {
		gate.Discard()
	}
	if interrupt {
		if err := tc.BroadcastInterruption(ctx); err != nil {
			return err
		}
	}
	return tc.PushFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
}

func (tc *TurnController) emitEager(ctx context.Context) error {
	tc.mu.Lock()
	if tc.eagerEmitted {
		tc.mu.Unlock()
		return nil
	}
	tc.eagerEmitted = true
	gate := tc.speculationGate
	tc.mu.Unlock()

	if gate != nil {
		gate.BeginSpeculation()
	}
	return tc.PushFrame(ctx, NewEagerUserTurnStoppedFrame(), pipeline.Downstream)
}

func (tc *TurnController) completeTurn(ctx context.Context) error {
	tc.mu.Lock()
	tc.userSpeaking = false
	tc.eagerEmitted = false
	analyzer := tc.analyzer
	gate := tc.speculationGate
	tc.mu.Unlock()

	if analyzer != nil {
		analyzer.Reset()
	}
	for _, st := range tc.startStrategies {
		st.Reset()
	}
	for _, ss := range tc.stopStrategies {
		ss.Reset()
	}
	if gate != nil {
		if err := gate.Release(ctx); err != nil {
			return err
		}
	}
	return tc.PushFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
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
	wasEager := tc.eagerEmitted
	allowInterrupt := tc.allowInterruptions
	botSpeaking := tc.botSpeaking
	gate := tc.speculationGate
	tc.mu.Unlock()

	if state == audio.VADStateSpeaking {
		if !wasSpeaking {
			// If custom startStrategies exist and exclude VAD (or gate VAD while bot speaks), let them gate.
			if tc.vadStartAllowed(botSpeaking) {
				return tc.beginTurn(ctx, allowInterrupt)
			}
			return nil
		}
		if wasEager {
			tc.mu.Lock()
			tc.eagerEmitted = false
			tc.mu.Unlock()
			if gate != nil {
				gate.Discard()
			}
		}
		return nil
	}

	if !wasSpeaking {
		return nil
	}

	if len(tc.stopStrategies) > 0 && (state == audio.VADStateStopping || state == audio.VADStateQuiet) {
		for _, ss := range tc.stopStrategies {
			dec, err := ss.EvaluateOnSilence(ctx, state)
			if err != nil {
				return err
			}
			if dec.Stop {
				return tc.completeTurn(ctx)
			}
			if dec.Eager {
				if err := tc.emitEager(ctx); err != nil {
					return err
				}
			}
		}
		if state != audio.VADStateQuiet {
			return nil
		}
		// When stop strategies are present, defer turn completion until a strategy returns Stop=true.
		return nil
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
		}
		return tc.completeTurn(ctx)
	}

	return nil
}

func (tc *TurnController) vadStartAllowed(botSpeaking bool) bool {
	if len(tc.startStrategies) == 0 {
		return true
	}
	for _, st := range tc.startStrategies {
		if vadStart, isVAD := st.(*VADTurnStartStrategy); isVAD {
			if !vadStart.OnlyWhenBotSilent || !botSpeaking {
				return true
			}
		}
	}
	return false
}
