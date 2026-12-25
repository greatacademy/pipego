package turns

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// FirstSpeechMuteStrategy mutes user input strictly while the bot is delivering its
// very first spoken utterance (between the first BotStartedSpeakingFrame and the first
// BotStoppedSpeakingFrame), allowing speech before the bot starts and normal barge-in thereafter.
type FirstSpeechMuteStrategy struct {
	mu           sync.Mutex
	firstStarted bool
	firstEnded   bool
}

// NewFirstSpeechMuteStrategy creates a FirstSpeechMuteStrategy.
func NewFirstSpeechMuteStrategy() *FirstSpeechMuteStrategy {
	return &FirstSpeechMuteStrategy{}
}

// ShouldMute returns true only during the bot's initial spoken utterance.
func (s *FirstSpeechMuteStrategy) ShouldMute(frame frames.Frame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.firstEnded {
		return false
	}
	switch frame.(type) {
	case *frames.BotStartedSpeakingFrame:
		s.firstStarted = true
	case *frames.BotStoppedSpeakingFrame:
		if s.firstStarted {
			s.firstEnded = true
			return false
		}
	}
	return s.firstStarted && !s.firstEnded
}

// AlwaysMuteStrategy unconditionally mutes incoming user input while enabled.
type AlwaysMuteStrategy struct {
	enabled atomic.Bool
}

// NewAlwaysMuteStrategy creates an AlwaysMuteStrategy initialized to enabled.
func NewAlwaysMuteStrategy(enabled bool) *AlwaysMuteStrategy {
	s := &AlwaysMuteStrategy{}
	s.enabled.Store(enabled)
	return s
}

// SetEnabled toggles whether user input is muted.
func (s *AlwaysMuteStrategy) SetEnabled(enabled bool) { s.enabled.Store(enabled) }

// Enabled reports whether AlwaysMuteStrategy is currently muting user input.
func (s *AlwaysMuteStrategy) Enabled() bool { return s.enabled.Load() }

// ShouldMute returns s.Enabled().
func (s *AlwaysMuteStrategy) ShouldMute(frames.Frame) bool { return s.enabled.Load() }

// VADTurnStartStrategy explicitly enables VAD-based turn starts when combined
// with other start strategies. When OnlyWhenBotSilent is true, VAD starts a turn
// only while the bot is silent, delegating barge-in while the bot is speaking to
// companion strategies such as TranscriptionStartStrategy.
type VADTurnStartStrategy struct {
	OnlyWhenBotSilent bool
}

// NewVADTurnStartStrategy creates a VADTurnStartStrategy.
func NewVADTurnStartStrategy() *VADTurnStartStrategy { return &VADTurnStartStrategy{} }

// NewQuietVADTurnStartStrategy creates a VADTurnStartStrategy that starts turns
// via VAD only while the bot is silent (preventing coughs or speaker echo from
// interrupting bot playback when paired with TranscriptionStartStrategy).
func NewQuietVADTurnStartStrategy() *VADTurnStartStrategy {
	return &VADTurnStartStrategy{OnlyWhenBotSilent: true}
}

// ShouldStartTurn defers to TurnController's VAD speech onset check.
func (*VADTurnStartStrategy) ShouldStartTurn(frames.Frame) (bool, bool) { return false, false }

// Reset is a no-op.
func (*VADTurnStartStrategy) Reset() {}

// TranscriptionStartStrategy starts a user turn once an interim or final transcription
// contains at least MinWords words (using WordCounter if set, or the CJK-aware CountWords).
type TranscriptionStartStrategy struct {
	MinWords    int
	Interrupt   bool
	WordCounter func(string) int
}

// NewTranscriptionStartStrategy creates a TranscriptionStartStrategy.
func NewTranscriptionStartStrategy(minWords int, interrupt bool) *TranscriptionStartStrategy {
	if minWords <= 0 {
		minWords = 1
	}
	return &TranscriptionStartStrategy{MinWords: minWords, Interrupt: interrupt}
}

// ShouldStartTurn checks TranscriptionFrame and InterimTranscriptionFrame word counts.
func (s *TranscriptionStartStrategy) ShouldStartTurn(frame frames.Frame) (bool, bool) {
	var text string
	switch f := frame.(type) {
	case *frames.TranscriptionFrame:
		text = f.Text
	case *frames.InterimTranscriptionFrame:
		text = f.Text
	default:
		return false, false
	}
	if (MinWordsStartStrategy{MinWords: s.MinWords, WordCounter: s.WordCounter}).Matches(text) {
		return true, s.Interrupt
	}
	return false, false
}

// Reset is a no-op.
func (*TranscriptionStartStrategy) Reset() {}

// WakePhraseStartStrategy starts a user turn when an interim or final transcription
// contains any configured wake phrase (staying active for KeepAwake after a wake match).
type WakePhraseStartStrategy struct {
	phrases   []string
	keepAwake time.Duration
	interrupt bool

	mu         sync.Mutex
	awakeUntil time.Time
}

// NewWakePhraseStartStrategy creates a WakePhraseStartStrategy.
func NewWakePhraseStartStrategy(phrases []string, keepAwake time.Duration, interrupt bool) *WakePhraseStartStrategy {
	norm := make([]string, 0, len(phrases))
	for _, p := range phrases {
		if t := strings.ToLower(strings.TrimSpace(p)); t != "" {
			norm = append(norm, t)
		}
	}
	if keepAwake <= 0 {
		keepAwake = 10 * time.Second
	}
	return &WakePhraseStartStrategy{
		phrases:   norm,
		keepAwake: keepAwake,
		interrupt: interrupt,
	}
}

// ShouldStartTurn matches wake phrases on incoming transcriptions.
func (s *WakePhraseStartStrategy) ShouldStartTurn(frame frames.Frame) (bool, bool) {
	var text string
	switch f := frame.(type) {
	case *frames.TranscriptionFrame:
		text = f.Text
	case *frames.InterimTranscriptionFrame:
		text = f.Text
	default:
		return false, false
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Before(s.awakeUntil) && strings.TrimSpace(text) != "" {
		s.awakeUntil = now.Add(s.keepAwake)
		return true, s.interrupt
	}
	lower := strings.ToLower(text)
	for _, p := range s.phrases {
		if strings.Contains(lower, p) {
			s.awakeUntil = now.Add(s.keepAwake)
			return true, s.interrupt
		}
	}
	return false, false
}

// Reset is a no-op (wake window persists across turns until KeepAwake expires).
func (*WakePhraseStartStrategy) Reset() {}

// ExternalTurnStartFrame explicitly signals an external push-to-talk or orchestrator turn start.
type ExternalTurnStartFrame struct {
	frames.Base
	Interrupt bool
}

// NewExternalTurnStartFrame creates an ExternalTurnStartFrame.
func NewExternalTurnStartFrame(interrupt bool) *ExternalTurnStartFrame {
	return &ExternalTurnStartFrame{
		Base:      frames.NewBase("ExternalTurnStartFrame", false),
		Interrupt: interrupt,
	}
}

// ExternalTurnStopFrame explicitly signals an external push-to-talk or orchestrator turn stop.
type ExternalTurnStopFrame struct {
	frames.Base
}

// NewExternalTurnStopFrame creates an ExternalTurnStopFrame.
func NewExternalTurnStopFrame() *ExternalTurnStopFrame {
	return &ExternalTurnStopFrame{
		Base: frames.NewBase("ExternalTurnStopFrame", false),
	}
}

// ExternalTurnStartStrategy starts a turn when ExternalTurnStartFrame arrives or Trigger() is called.
type ExternalTurnStartStrategy struct {
	interrupt bool
	pending   atomic.Bool
}

// NewExternalTurnStartStrategy creates an ExternalTurnStartStrategy.
func NewExternalTurnStartStrategy(interrupt bool) *ExternalTurnStartStrategy {
	return &ExternalTurnStartStrategy{interrupt: interrupt}
}

// Trigger arms an immediate turn start on the next evaluated frame.
func (s *ExternalTurnStartStrategy) Trigger() { s.pending.Store(true) }

// ShouldStartTurn starts on ExternalTurnStartFrame or armed Trigger().
func (s *ExternalTurnStartStrategy) ShouldStartTurn(frame frames.Frame) (bool, bool) {
	if f, ok := frame.(*ExternalTurnStartFrame); ok {
		s.pending.Store(false)
		return true, f.Interrupt
	}
	if s.pending.Swap(false) {
		return true, s.interrupt
	}
	return false, false
}

// Reset clears any pending external start flag.
func (s *ExternalTurnStartStrategy) Reset() { s.pending.Store(false) }

// ExternalUserTurnStartStrategy is a symmetric alias for ExternalTurnStartStrategy
// pairing with ExternalUserTurnStopStrategy for push-to-talk workflows.
type ExternalUserTurnStartStrategy = ExternalTurnStartStrategy

// NewExternalUserTurnStartStrategy creates an ExternalUserTurnStartStrategy.
func NewExternalUserTurnStartStrategy(interrupt bool) *ExternalUserTurnStartStrategy {
	return NewExternalTurnStartStrategy(interrupt)
}

// ExternalUserTurnStopStrategy stops a user turn ONLY when ExternalTurnStopFrame arrives or Trigger() is called.
type ExternalUserTurnStopStrategy struct {
	pending atomic.Bool
}

// NewExternalUserTurnStopStrategy creates an ExternalUserTurnStopStrategy.
func NewExternalUserTurnStopStrategy() *ExternalUserTurnStopStrategy {
	return &ExternalUserTurnStopStrategy{}
}

// Trigger arms an immediate turn stop on the next evaluated frame or silence check.
func (s *ExternalUserTurnStopStrategy) Trigger() { s.pending.Store(true) }

// ObserveFrame is a no-op.
func (*ExternalUserTurnStopStrategy) ObserveFrame(frames.Frame) {}

// EvaluateOnSilence stops only if Trigger() was called.
func (s *ExternalUserTurnStopStrategy) EvaluateOnSilence(context.Context, audio.VADState) (TurnStopDecision, error) {
	if s.pending.Swap(false) {
		return TurnStopDecision{Stop: true}, nil
	}
	return TurnStopDecision{}, nil
}

// EvaluateOnFrame stops when ExternalTurnStopFrame arrives or Trigger() was called.
func (s *ExternalUserTurnStopStrategy) EvaluateOnFrame(_ context.Context, frame frames.Frame) (TurnStopDecision, error) {
	if _, ok := frame.(*ExternalTurnStopFrame); ok {
		s.pending.Store(false)
		return TurnStopDecision{Stop: true}, nil
	}
	if s.pending.Swap(false) {
		return TurnStopDecision{Stop: true}, nil
	}
	return TurnStopDecision{}, nil
}

// Reset clears any pending external stop flag.
func (s *ExternalUserTurnStopStrategy) Reset() { s.pending.Store(false) }

// EagerUserTurnStopStrategy emits an eager speculative stop decision during
// VADStateStopping (once silence or optional TurnAnalyzer probability reaches
// EagerThreshold) and confirms Stop=true once VAD reaches VADStateQuiet (and
// optional analyzer confirms completion).
type EagerUserTurnStopStrategy struct {
	analyzer       TurnAnalyzer
	eagerThreshold float64
}

// NewEagerUserTurnStopStrategy creates an EagerUserTurnStopStrategy.
func NewEagerUserTurnStopStrategy(analyzer TurnAnalyzer, eagerThreshold float64) *EagerUserTurnStopStrategy {
	if eagerThreshold <= 0 {
		eagerThreshold = 0.5
	}
	return &EagerUserTurnStopStrategy{
		analyzer:       analyzer,
		eagerThreshold: eagerThreshold,
	}
}

// ObserveFrame feeds raw audio into the strategy's analyzer if configured.
func (s *EagerUserTurnStopStrategy) ObserveFrame(frame frames.Frame) {
	if s.analyzer == nil {
		return
	}
	if af, ok := frame.(*frames.InputAudioRawFrame); ok {
		s.analyzer.AppendAudio(af.Audio, af.SampleRate)
	}
}

// EvaluateOnSilence triggers Eager=true on VADStateStopping and Stop=true on VADStateQuiet.
func (s *EagerUserTurnStopStrategy) EvaluateOnSilence(ctx context.Context, state audio.VADState) (TurnStopDecision, error) {
	switch state {
	case audio.VADStateStopping:
		if s.analyzer == nil {
			return TurnStopDecision{Eager: true}, nil
		}
		pred, err := s.analyzer.PredictEndOfTurn(ctx)
		if err != nil {
			return TurnStopDecision{}, err
		}
		if pred.Complete || pred.Probability >= s.eagerThreshold {
			return TurnStopDecision{Eager: true}, nil
		}
	case audio.VADStateQuiet:
		if s.analyzer == nil {
			return TurnStopDecision{Stop: true}, nil
		}
		pred, err := s.analyzer.PredictEndOfTurn(ctx)
		if err != nil {
			return TurnStopDecision{}, err
		}
		if pred.Complete {
			return TurnStopDecision{Stop: true}, nil
		}
	case audio.VADStateQuiet - 1, audio.VADStateStarting, audio.VADStateSpeaking:
	default:
	}
	return TurnStopDecision{}, nil
}

// EvaluateOnFrame returns an empty decision.
func (*EagerUserTurnStopStrategy) EvaluateOnFrame(context.Context, frames.Frame) (TurnStopDecision, error) {
	return TurnStopDecision{}, nil
}

// Reset resets any attached analyzer.
func (s *EagerUserTurnStopStrategy) Reset() {
	if s.analyzer != nil {
		s.analyzer.Reset()
	}
}

// ClassifierUserTurnStopStrategy evaluates accumulated turn transcripts with a
// semantic classifier when VAD reaches VADStateQuiet.
type ClassifierUserTurnStopStrategy struct {
	classify  func(ctx context.Context, transcript string) (complete bool, confidence float64, err error)
	threshold float64

	mu    sync.Mutex
	parts []string
}

// NewClassifierUserTurnStopStrategy creates a ClassifierUserTurnStopStrategy.
func NewClassifierUserTurnStopStrategy(
	threshold float64,
	classify func(ctx context.Context, transcript string) (complete bool, confidence float64, err error),
) *ClassifierUserTurnStopStrategy {
	if threshold <= 0 {
		threshold = 0.5
	}
	return &ClassifierUserTurnStopStrategy{
		classify:  classify,
		threshold: threshold,
	}
}

// ObserveFrame records final and interim transcriptions during the active turn.
func (s *ClassifierUserTurnStopStrategy) ObserveFrame(frame frames.Frame) {
	if tf, ok := frame.(*frames.TranscriptionFrame); ok && strings.TrimSpace(tf.Text) != "" {
		s.mu.Lock()
		s.parts = append(s.parts, strings.TrimSpace(tf.Text))
		s.mu.Unlock()
	}
}

// EvaluateOnSilence runs the classifier when VAD reaches VADStateQuiet.
func (s *ClassifierUserTurnStopStrategy) EvaluateOnSilence(ctx context.Context, state audio.VADState) (TurnStopDecision, error) {
	if state != audio.VADStateQuiet || s.classify == nil {
		return TurnStopDecision{}, nil
	}
	s.mu.Lock()
	transcript := strings.Join(s.parts, " ")
	s.mu.Unlock()
	if transcript == "" {
		return TurnStopDecision{}, nil
	}
	complete, conf, err := s.classify(ctx, transcript)
	if err != nil {
		return TurnStopDecision{}, err
	}
	if complete && conf >= s.threshold {
		return TurnStopDecision{Stop: true}, nil
	}
	return TurnStopDecision{}, nil
}

// EvaluateOnFrame also checks classification immediately upon final TranscriptionFrame if desired.
func (s *ClassifierUserTurnStopStrategy) EvaluateOnFrame(ctx context.Context, frame frames.Frame) (TurnStopDecision, error) {
	if _, ok := frame.(*frames.TranscriptionFrame); !ok {
		return TurnStopDecision{}, nil
	}
	return s.EvaluateOnSilence(ctx, audio.VADStateQuiet)
}

// Reset clears the accumulated turn transcript.
func (s *ClassifierUserTurnStopStrategy) Reset() {
	s.mu.Lock()
	s.parts = s.parts[:0]
	s.mu.Unlock()
}

// LLMTurnCompletionStopStrategy consults an LLM turn-completeness function to
// distinguish mid-thought pauses from finished turns, falling back to MaxIncompleteWait
// if the user remains silent after an incomplete utterance.
type LLMTurnCompletionStopStrategy struct {
	checkComplete     func(ctx context.Context, transcript string) (bool, error)
	maxIncompleteWait time.Duration

	mu              sync.Mutex
	transcript      string
	incompleteSince time.Time
}

// NewLLMTurnCompletionStopStrategy creates an LLMTurnCompletionStopStrategy.
func NewLLMTurnCompletionStopStrategy(
	maxIncompleteWait time.Duration,
	checkComplete func(ctx context.Context, transcript string) (bool, error),
) *LLMTurnCompletionStopStrategy {
	if maxIncompleteWait <= 0 {
		maxIncompleteWait = 2500 * time.Millisecond
	}
	return &LLMTurnCompletionStopStrategy{
		checkComplete:     checkComplete,
		maxIncompleteWait: maxIncompleteWait,
	}
}

// ObserveFrame updates the turn transcript and resets the incomplete-silence timer when new speech arrives.
func (s *LLMTurnCompletionStopStrategy) ObserveFrame(frame frames.Frame) {
	if tf, ok := frame.(*frames.TranscriptionFrame); ok && strings.TrimSpace(tf.Text) != "" {
		s.mu.Lock()
		if s.transcript == "" {
			s.transcript = strings.TrimSpace(tf.Text)
		} else {
			s.transcript += " " + strings.TrimSpace(tf.Text)
		}
		s.incompleteSince = time.Time{}
		s.mu.Unlock()
	}
}

// EvaluateOnSilence asks the LLM completeness checker on VADStateQuiet, honoring maxIncompleteWait on incomplete turns.
func (s *LLMTurnCompletionStopStrategy) EvaluateOnSilence(ctx context.Context, state audio.VADState) (TurnStopDecision, error) {
	if state != audio.VADStateQuiet {
		return TurnStopDecision{}, nil
	}
	s.mu.Lock()
	text := s.transcript
	since := s.incompleteSince
	s.mu.Unlock()

	if text == "" {
		return TurnStopDecision{}, nil
	}
	if !since.IsZero() && time.Since(since) >= s.maxIncompleteWait {
		return TurnStopDecision{Stop: true}, nil
	}
	if s.checkComplete == nil {
		return TurnStopDecision{Stop: true}, nil
	}
	done, err := s.checkComplete(ctx, text)
	if err != nil {
		return TurnStopDecision{}, err
	}
	if done {
		return TurnStopDecision{Stop: true}, nil
	}
	s.mu.Lock()
	if s.incompleteSince.IsZero() {
		s.incompleteSince = time.Now()
	}
	s.mu.Unlock()
	return TurnStopDecision{}, nil
}

// EvaluateOnFrame returns an empty decision (silence triggers LLM turn check).
func (*LLMTurnCompletionStopStrategy) EvaluateOnFrame(context.Context, frames.Frame) (TurnStopDecision, error) {
	return TurnStopDecision{}, nil
}

// Reset clears the buffered transcript and timer.
func (s *LLMTurnCompletionStopStrategy) Reset() {
	s.mu.Lock()
	s.transcript = ""
	s.incompleteSince = time.Time{}
	s.mu.Unlock()
}

// DeferredUserTurnStopStrategy wraps an inner TurnStopStrategy and holds a positive
// Stop decision for HoldDuration before confirming, cancelling if speech resumes.
type DeferredUserTurnStopStrategy struct {
	inner        TurnStopStrategy
	holdDuration time.Duration

	mu        sync.Mutex
	holdStart time.Time
}

// NewDeferredUserTurnStopStrategy wraps inner with a holdDuration confirmation window.
func NewDeferredUserTurnStopStrategy(inner TurnStopStrategy, holdDuration time.Duration) *DeferredUserTurnStopStrategy {
	return &DeferredUserTurnStopStrategy{
		inner:        inner,
		holdDuration: holdDuration,
	}
}

// ObserveFrame forwards frames to inner.
func (s *DeferredUserTurnStopStrategy) ObserveFrame(frame frames.Frame) {
	if s.inner != nil {
		s.inner.ObserveFrame(frame)
	}
}

// EvaluateOnSilence holds inner Stop=true until holdDuration elapses in VADStateQuiet.
func (s *DeferredUserTurnStopStrategy) EvaluateOnSilence(ctx context.Context, state audio.VADState) (TurnStopDecision, error) {
	if state == audio.VADStateSpeaking || state == audio.VADStateStarting {
		s.mu.Lock()
		s.holdStart = time.Time{}
		s.mu.Unlock()
		return TurnStopDecision{}, nil
	}
	var dec TurnStopDecision
	if s.inner != nil {
		var err error
		dec, err = s.inner.EvaluateOnSilence(ctx, state)
		if err != nil {
			return TurnStopDecision{}, err
		}
	} else if state == audio.VADStateQuiet {
		dec.Stop = true
	}
	if !dec.Stop {
		return dec, nil
	}
	if s.holdDuration <= 0 {
		return dec, nil
	}
	now := time.Now()
	s.mu.Lock()
	if s.holdStart.IsZero() {
		s.holdStart = now
		s.mu.Unlock()
		return TurnStopDecision{Eager: dec.Eager}, nil
	}
	ready := now.Sub(s.holdStart) >= s.holdDuration
	s.mu.Unlock()
	if ready {
		return TurnStopDecision{Stop: true}, nil
	}
	return TurnStopDecision{Eager: dec.Eager}, nil
}

// EvaluateOnFrame forwards to inner.
func (s *DeferredUserTurnStopStrategy) EvaluateOnFrame(ctx context.Context, frame frames.Frame) (TurnStopDecision, error) {
	if s.inner == nil {
		return TurnStopDecision{}, nil
	}
	return s.inner.EvaluateOnFrame(ctx, frame)
}

// Reset clears the hold timer and resets inner.
func (s *DeferredUserTurnStopStrategy) Reset() {
	s.mu.Lock()
	s.holdStart = time.Time{}
	s.mu.Unlock()
	if s.inner != nil {
		s.inner.Reset()
	}
}

// EmptyUserTurnProcessor filters out UserStoppedSpeakingFrame turns where no
// non-empty TranscriptionFrame was produced (e.g. coughs or transient mic clicks
// that triggered VAD without speech), preventing wasted empty LLM completions.
type EmptyUserTurnProcessor struct {
	*pipeline.BaseProcessor
	onEmptyTurn func(ctx context.Context)

	mu            sync.Mutex
	inTurn        bool
	hasTranscript bool
}

// NewEmptyUserTurnProcessor creates an EmptyUserTurnProcessor with an optional callback.
func NewEmptyUserTurnProcessor(onEmptyTurn func(ctx context.Context)) *EmptyUserTurnProcessor {
	p := &EmptyUserTurnProcessor{onEmptyTurn: onEmptyTurn}
	p.BaseProcessor = pipeline.NewBaseProcessor("EmptyUserTurnProcessor", p.handleFrame)
	return p
}

func (p *EmptyUserTurnProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return p.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		p.mu.Lock()
		p.inTurn = true
		p.hasTranscript = false
		p.mu.Unlock()
		return p.PushFrame(ctx, frame, dir)
	case *frames.TranscriptionFrame:
		if strings.TrimSpace(f.Text) == "" {
			return nil
		}
		p.mu.Lock()
		p.hasTranscript = true
		p.mu.Unlock()
		return p.PushFrame(ctx, frame, dir)
	case *frames.UserStoppedSpeakingFrame:
		p.mu.Lock()
		wasInTurn := p.inTurn
		hadText := p.hasTranscript
		p.inTurn = false
		p.hasTranscript = false
		p.mu.Unlock()
		if wasInTurn && !hadText {
			if p.onEmptyTurn != nil {
				p.onEmptyTurn(ctx)
			}
			return nil
		}
		return p.PushFrame(ctx, frame, dir)
	}
	return p.PushFrame(ctx, frame, dir)
}
