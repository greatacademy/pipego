// Example resilient-agent composes PipeGo's production reliability mechanisms
// inspired by LiveKit & LiveKit Agents into a single voice pipeline:
// FallbackProcessor (FirstTokenTimeout + Sticky failover), GuardrailProcessor
// (user-turn steer + sentence-level block), SentenceStreamPacer, FillerScheduler,
// equal-power BackgroundAudioPlayer, and PII-redacted SessionReport.
package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func runResilientAgentDemo(ctx context.Context) (*eval.SessionReport, string, error) {
	lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are a banking assistant."})

	// 1. Multi-provider FallbackProcessor: primary fails, backup serves smoothly.
	llmFallback, err := pipeline.NewFallbackProcessor("LLMFallback", pipeline.FallbackConfig{
		AttemptTimeout:    2 * time.Second,
		FirstTokenTimeout: 200 * time.Millisecond,
		Sticky:            true,
		Match: func(f frames.Frame) bool {
			_, ok := f.(*frames.TranscriptionFrame)
			return ok
		},
	},
		pipeline.FallbackCandidate{
			Name: "primary-llm",
			Execute: func(_ context.Context, _ frames.Frame, _ func(frames.Frame) error) error {
				return errors.New("primary 503 overloaded")
			},
		},
		pipeline.FallbackCandidate{
			Name: "backup-llm",
			Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
				_ = emit(frames.NewLLMFullResponseStartFrame())
				_ = emit(frames.NewLLMTextFrame("I verified your account safely. "))
				_ = emit(frames.NewLLMTextFrame("Receipt sent to user@example.com. "))
				_ = emit(frames.NewLLMTextFrame("Never share SECRET_TOKEN."))
				return emit(frames.NewLLMFullResponseEndFrame())
			},
		},
	)
	if err != nil {
		return nil, "", err
	}

	// 2. Runtime GuardrailProcessors: user-turn steer before LLM, sentence-level block after LLM.
	userGuard := llm.NewGuardrailProcessor(llm.GuardrailConfig{
		Context: lctx,
		Hooks:   []llm.GuardrailHook{llm.HookUserTurn},
		Evaluator: func(_ context.Context, _ llm.GuardrailHook, text string) (llm.GuardrailDecision, error) {
			if strings.Contains(strings.ToLower(text), "account") {
				return llm.GuardrailDecision{
					Action:       llm.GuardrailSteer,
					Instructions: "Always confirm identity before disclosing account details.",
				}, nil
			}
			return llm.GuardrailDecision{Action: llm.GuardrailAllow}, nil
		},
	})
	agentGuard := llm.NewGuardrailProcessor(llm.GuardrailConfig{
		Hooks: []llm.GuardrailHook{llm.HookAgentSentence},
		Evaluator: func(_ context.Context, _ llm.GuardrailHook, text string) (llm.GuardrailDecision, error) {
			if strings.Contains(text, "SECRET_TOKEN") {
				return llm.GuardrailDecision{
					Action: llm.GuardrailBlock,
					Say:    "For your security, I cannot disclose internal tokens.",
				}, nil
			}
			return llm.GuardrailDecision{Action: llm.GuardrailAllow}, nil
		},
	})

	// 3. Audio-budget TTS SentenceStreamPacer + dwell-aware FillerScheduler.
	pacer := llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
		MinRemainingAudio: 5 * time.Second,
		MaxTextLength:     300,
		RemainingAudio:    func() time.Duration { return 8 * time.Second },
	})
	filler := llm.NewFillerScheduler(llm.FillerConfig{
		Delay:    500 * time.Millisecond,
		MaxSteps: 1,
	})

	// 4. Equal-power BackgroundAudioPlayer ready to mix thinking ambience.
	bgClip := audio.ClipConfig{
		PCM:        make([]byte, 3200),
		Volume:     0.2,
		FadeIn:     20 * time.Millisecond,
		FadeOut:    20 * time.Millisecond,
		Loop:       true,
		SampleRate: 16000,
	}
	bgPlayer := audio.NewBackgroundAudioPlayer(16000, &bgClip, nil)
	_ = bgPlayer.Mix(make([]byte, 640))

	// 5. PII-redacted SessionReportBuilder attached as observer.
	recOpts := eval.DefaultRecordingOptions()
	recOpts.Redaction = true
	reporter := eval.NewSessionReportBuilder("resilient-sess-1", recOpts)

	p := pipeline.New(userGuard, filler, llmFallback, agentGuard, pacer)
	p.SetObservers([]pipeline.Observer{reporter})

	if err := p.Start(ctx); err != nil {
		return nil, "", err
	}
	_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame("Check my account, call 415-555-0142", "u1", "en"), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	_ = p.Stop(context.Background())

	report := reporter.Build()
	var buf bytes.Buffer
	_ = report.WriteJSON(&buf)
	return report, llmFallback.ActiveProvider(), nil
}

func main() {
	report, active, err := runResilientAgentDemo(context.Background())
	if err != nil {
		slog.Error("resilient-agent failed", "error", err)
		return
	}
	slog.Info("resilient-agent completed",
		"active_provider", active,
		"events", len(report.Events),
		"conversation_turns", len(report.Conversation),
	)
}
