package eval

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// ConversationTurn records a single user-to-bot exchange during an autonomous simulation or audio run.
type ConversationTurn struct {
	TurnIndex int           `json:"turn_index"`
	UserText  string        `json:"user_text"`
	BotText   string        `json:"bot_text"`
	ToolCalls []string      `json:"tool_calls,omitempty"`
	Latency   time.Duration `json:"latency_ns"`
}

// Persona defines an autonomous simulated user driven by an LLM or deterministic policy.
type Persona struct {
	Name             string
	SystemPrompt     string
	Goal             string
	InitialUtterance string
	// NextUtterance inspects the conversation history so far and generates the user's
	// next reply, returning done=true when the persona's goal is satisfied or the conversation ends.
	NextUtterance func(ctx context.Context, history []ConversationTurn) (utterance string, done bool, err error)
}

// SimulationJudgeFunc scores a completed multi-turn simulation transcript against the persona's goal.
type SimulationJudgeFunc func(ctx context.Context, persona Persona, history []ConversationTurn) (score float64, passed bool, summary string, err error)

// SimulationConfig configures RunSimulation.
type SimulationConfig struct {
	Persona     Persona
	MaxTurns    int
	TurnTimeout time.Duration
	Judge       SimulationJudgeFunc
}

// RecordedEvent captures a timestamped frame or tool-call event observed during evaluation.
type RecordedEvent struct {
	FrameName    string
	FunctionName string
	ToolCallID   string
	Detail       string
	Timestamp    time.Time
}

// EventMatcher provides fluent assertions over recorded frame sequences and tool invocations.
type EventMatcher struct {
	events []RecordedEvent
}

// NewEventMatcher wraps a slice of RecordedEvents.
func NewEventMatcher(events []RecordedEvent) *EventMatcher {
	return &EventMatcher{events: append([]RecordedEvent(nil), events...)}
}

// Events returns a copy of all recorded events.
func (m *EventMatcher) Events() []RecordedEvent {
	return append([]RecordedEvent(nil), m.events...)
}

// ExpectToolCalled fails with an error if toolName was never invoked.
func (m *EventMatcher) ExpectToolCalled(toolName string) error {
	for _, ev := range m.events {
		if ev.FrameName == "FunctionCallInProgressFrame" && ev.FunctionName == toolName {
			return nil
		}
	}
	return fmt.Errorf("expected tool %q to be called", toolName)
}

// ExpectToolOrder verifies that the named tools were invoked in the given relative order.
func (m *EventMatcher) ExpectToolOrder(toolNames ...string) error {
	if len(toolNames) == 0 {
		return nil
	}
	idx := 0
	for _, ev := range m.events {
		if ev.FrameName == "FunctionCallInProgressFrame" && ev.FunctionName == toolNames[idx] {
			idx++
			if idx == len(toolNames) {
				return nil
			}
		}
	}
	return fmt.Errorf("expected tool order %v, stalled at %q", toolNames, toolNames[idx])
}

// ExpectFrameSequence verifies that frameNames appeared downstream in the specified relative order.
func (m *EventMatcher) ExpectFrameSequence(frameNames ...string) error {
	if len(frameNames) == 0 {
		return nil
	}
	idx := 0
	for _, ev := range m.events {
		if ev.FrameName == frameNames[idx] {
			idx++
			if idx == len(frameNames) {
				return nil
			}
		}
	}
	return fmt.Errorf("expected frame sequence %v, missing %q", frameNames, frameNames[idx])
}

// ExpectNoErrors verifies that no ErrorFrame was observed.
func (m *EventMatcher) ExpectNoErrors() error {
	for _, ev := range m.events {
		if ev.FrameName == "ErrorFrame" {
			return fmt.Errorf("unexpected ErrorFrame observed: %s", ev.Detail)
		}
	}
	return nil
}

// SimulationReport summarizes an autonomous multi-turn persona evaluation run.
type SimulationReport struct {
	PersonaName string             `json:"persona_name"`
	Goal        string             `json:"goal"`
	GoalReached bool               `json:"goal_reached"`
	Passed      bool               `json:"passed"`
	Score       float64            `json:"score"`
	Summary     string             `json:"summary,omitempty"`
	Turns       []ConversationTurn `json:"turns"`
	Events      []RecordedEvent    `json:"-"`
}

// Matcher returns an EventMatcher over all pipeline events recorded during the simulation.
func (r *SimulationReport) Matcher() *EventMatcher {
	return NewEventMatcher(r.Events)
}

// RunSimulation executes an autonomous multi-turn conversation between cfg.Persona and processors.
func RunSimulation(ctx context.Context, cfg SimulationConfig, processors ...pipeline.Processor) (*SimulationReport, error) {
	if cfg.MaxTurns <= 0 {
		cfg.MaxTurns = 6
	}
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 5 * time.Second
	}

	var mu sync.Mutex
	var textBuf strings.Builder
	var turnTools []string
	var allEvents []RecordedEvent
	turnDone := make(chan struct {
		reply string
		tools []string
	}, 8)

	tap := pipeline.FuncProcessor("SimCapture", func(pctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		typeName, _, _ := strings.Cut(f.Name(), "#")
		ev := RecordedEvent{FrameName: typeName, Timestamp: time.Now()}
		switch v := f.(type) {
		case *frames.FunctionCallInProgressFrame:
			ev.FunctionName = v.FunctionName
			ev.ToolCallID = v.ToolCallID
			mu.Lock()
			turnTools = append(turnTools, v.FunctionName)
			mu.Unlock()
		case *frames.FunctionCallResultFrame:
			ev.FunctionName = v.FunctionName
			ev.ToolCallID = v.ToolCallID
		case *frames.ErrorFrame:
			if v.Err != nil {
				ev.Detail = v.Err.Error()
			}
		case *frames.LLMFullResponseStartFrame:
			if dir == pipeline.Downstream {
				mu.Lock()
				textBuf.Reset()
				mu.Unlock()
			}
		case *frames.LLMTextFrame:
			if dir == pipeline.Downstream {
				mu.Lock()
				textBuf.WriteString(v.Text)
				mu.Unlock()
			}
		case *frames.LLMFullResponseEndFrame:
			if dir == pipeline.Downstream {
				mu.Lock()
				reply := strings.TrimSpace(textBuf.String())
				tools := append([]string(nil), turnTools...)
				textBuf.Reset()
				turnTools = turnTools[:0]
				mu.Unlock()
				select {
				case turnDone <- struct {
					reply string
					tools []string
				}{reply: reply, tools: tools}:
				default:
				}
			}
		}
		mu.Lock()
		allEvents = append(allEvents, ev)
		mu.Unlock()
		return bp.PushFrame(pctx, f, dir)
	})

	all := append(append([]pipeline.Processor(nil), processors...), tap)
	p := pipeline.New(all...)
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if err := p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream); err != nil {
		return nil, err
	}

	report := &SimulationReport{
		PersonaName: cfg.Persona.Name,
		Goal:        cfg.Persona.Goal,
		Passed:      true,
		Score:       1.0,
	}

	nextUser := strings.TrimSpace(cfg.Persona.InitialUtterance)
	for turnIdx := 1; turnIdx <= cfg.MaxTurns; turnIdx++ {
		if nextUser == "" && cfg.Persona.NextUtterance != nil {
			u, done, err := cfg.Persona.NextUtterance(ctx, report.Turns)
			if err != nil {
				return report, err
			}
			if done {
				report.GoalReached = true
				break
			}
			nextUser = strings.TrimSpace(u)
		}
		if nextUser == "" {
			break
		}

		start := time.Now()
		_ = p.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame(nextUser, "sim-user", "en"), pipeline.Downstream)
		_ = p.QueueFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)

		timer := time.NewTimer(cfg.TurnTimeout)
		var outcome struct {
			reply string
			tools []string
		}
		select {
		case outcome = <-turnDone:
			timer.Stop()
		case <-timer.C:
			report.Passed = false
			report.Summary = fmt.Sprintf("turn %d timed out after %v", turnIdx, cfg.TurnTimeout)
			mu.Lock()
			report.Events = append([]RecordedEvent(nil), allEvents...)
			mu.Unlock()
			return report, nil
		case <-ctx.Done():
			timer.Stop()
			return report, ctx.Err()
		}

		report.Turns = append(report.Turns, ConversationTurn{
			TurnIndex: turnIdx,
			UserText:  nextUser,
			BotText:   outcome.reply,
			ToolCalls: outcome.tools,
			Latency:   time.Since(start),
		})

		if cfg.Persona.NextUtterance == nil {
			report.GoalReached = true
			break
		}
		u, done, err := cfg.Persona.NextUtterance(ctx, report.Turns)
		if err != nil {
			return report, err
		}
		if done {
			report.GoalReached = true
			break
		}
		nextUser = strings.TrimSpace(u)
	}

	_ = p.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()

	mu.Lock()
	report.Events = append([]RecordedEvent(nil), allEvents...)
	mu.Unlock()

	if cfg.Judge != nil {
		score, passed, summary, err := cfg.Judge(ctx, cfg.Persona, report.Turns)
		if err != nil {
			return report, err
		}
		report.Score = score
		report.Passed = passed
		report.Summary = summary
	}
	return report, nil
}

// UserSpeechSynthesizer converts scripted user text into PCM16 mono audio for audio-driven pipeline tests.
type UserSpeechSynthesizer func(ctx context.Context, text string) (pcm16 []byte, sampleRate int, err error)

// AudioTurn defines one audio-injected user utterance (via raw PCM16 or UserText + UserSpeechSynthesizer).
type AudioTurn struct {
	UserText          string
	AudioPCM          []byte
	SampleRate        int
	TrailingSilenceMs int
	Timeout           time.Duration
	Assertions        []Assertion
}

// AudioScenario defines an end-to-end audio-driven pipeline evaluation scenario.
type AudioScenario struct {
	Name        string
	Synthesizer UserSpeechSynthesizer
	Turns       []AudioTurn
}

// RunAudioScenario streams 20ms InputAudioRawFrame chunks (plus trailing silence for VAD/TurnController)
// into processors and verifies the resulting LLM/TTS bot responses.
func RunAudioScenario(ctx context.Context, scenario AudioScenario, processors []pipeline.Processor, opts ...RunOption) (*Report, error) {
	var cfg RunConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var mu sync.Mutex
	var buf strings.Builder
	turnDone := make(chan string, 8)

	capture := pipeline.FuncProcessor("AudioEvalCapture", func(pctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.LLMFullResponseStartFrame:
				mu.Lock()
				buf.Reset()
				mu.Unlock()
			case *frames.LLMTextFrame:
				mu.Lock()
				buf.WriteString(v.Text)
				mu.Unlock()
			case *frames.LLMFullResponseEndFrame:
				mu.Lock()
				reply := strings.TrimSpace(buf.String())
				buf.Reset()
				mu.Unlock()
				select {
				case turnDone <- reply:
				default:
				}
			}
		}
		return bp.PushFrame(pctx, f, dir)
	})

	all := append(append([]pipeline.Processor(nil), processors...), capture)
	p := pipeline.New(all...)
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if err := p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream); err != nil {
		return nil, err
	}

	report := &Report{
		Scenario: scenario.Name,
		Passed:   true,
		Turns:    make([]TurnResult, 0, len(scenario.Turns)),
	}

	for _, turn := range scenario.Turns {
		pcm := turn.AudioPCM
		sr := turn.SampleRate
		if len(pcm) == 0 && turn.UserText != "" && scenario.Synthesizer != nil {
			var err error
			pcm, sr, err = scenario.Synthesizer(ctx, turn.UserText)
			if err != nil {
				return report, fmt.Errorf("synthesize user audio: %w", err)
			}
		}
		if sr <= 0 {
			sr = 16000
		}
		silenceMs := turn.TrailingSilenceMs
		if silenceMs <= 0 {
			silenceMs = 400
		}

		start := time.Now()
		chunkBytes := (sr / 50) * 2 // 20ms mono PCM16
		for off := 0; off < len(pcm); off += chunkBytes {
			end := off + chunkBytes
			if end > len(pcm) {
				end = len(pcm)
			}
			_ = p.QueueFrame(ctx, frames.NewInputAudioRawFrame(pcm[off:end], sr, 1), pipeline.Downstream)
		}
		silenceChunks := silenceMs / 20
		zeroChunk := make([]byte, chunkBytes)
		for i := 0; i < silenceChunks; i++ {
			_ = p.QueueFrame(ctx, frames.NewInputAudioRawFrame(zeroChunk, sr, 1), pipeline.Downstream)
		}

		timeout := turn.Timeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		timer := time.NewTimer(timeout)
		var botText string
		var timedOut bool
		select {
		case botText = <-turnDone:
			timer.Stop()
		case <-timer.C:
			timedOut = true
		case <-ctx.Done():
			timer.Stop()
			return report, ctx.Err()
		}

		latency := time.Since(start)
		tr := TurnResult{
			UserText: turn.UserText,
			BotText:  botText,
			Latency:  latency,
			Passed:   !timedOut,
		}
		if timedOut {
			tr.Failures = append(tr.Failures, fmt.Sprintf("audio turn timed out after %v", timeout))
		} else {
			tr.Failures = evaluateAssertions(ctx, turn.UserText, botText, latency, turn.Assertions, cfg.Judge)
			if len(tr.Failures) > 0 {
				tr.Passed = false
			}
		}
		if !tr.Passed {
			report.Passed = false
		}
		report.Turns = append(report.Turns, tr)
	}

	_ = p.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	return report, nil
}
