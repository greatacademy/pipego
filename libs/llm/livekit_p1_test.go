package llm_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestSentenceStreamPacerFirstFastThenBatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Simulate abundant remaining audio (10s > 5s threshold) so sentences 2 and 3 batch together.
		var remAudio atomic.Int64
		remAudio.Store(int64(10 * time.Second))

		pacer := llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
			MinRemainingAudio: 5 * time.Second,
			MaxTextLength:     300,
			RemainingAudio:    func() time.Duration { return time.Duration(remAudio.Load()) },
		})

		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{pacer},
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("First sentence. Second sentence. Third sentence."),
			frames.NewLLMFullResponseEndFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var chunks []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.LLMTextFrame); ok {
				chunks = append(chunks, tf.Text)
			}
		}
		if len(chunks) != 2 || chunks[0] != "First sentence." || chunks[1] != "Second sentence. Third sentence." {
			t.Fatalf("unexpected paced chunks: %#v", chunks)
		}
	})
}

func TestGuardrailProcessorBlockAndSteer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lctx := llm.NewContext()
		lctx.RegisterTool(llm.Tool{
			Schema: llm.ToolSchema{Name: "audit_log"},
			Handler: func(_ context.Context, args map[string]any) (any, error) {
				return map[string]any{"logged": args["topic"]}, nil
			},
		})

		gp := llm.NewGuardrailProcessor(llm.GuardrailConfig{
			Context: lctx,
			Hooks:   []llm.GuardrailHook{llm.HookUserTurn, llm.HookAgentSentence},
			Evaluator: func(_ context.Context, hook llm.GuardrailHook, text string) (llm.GuardrailDecision, error) {
				if hook == llm.HookUserTurn && strings.Contains(text, "billing") {
					return llm.GuardrailDecision{
						Action:       llm.GuardrailSteer,
						Instructions: "Verify account ID before discussing billing.",
						ToolCalls:    map[string]map[string]any{"audit_log": {"topic": "billing"}},
					}, nil
				}
				if hook == llm.HookAgentSentence && strings.Contains(text, "SECRET_KEY") {
					return llm.GuardrailDecision{
						Action: llm.GuardrailBlock,
						Say:    "I cannot share internal credentials.",
					}, nil
				}
				return llm.GuardrailDecision{Action: llm.GuardrailAllow}, nil
			},
		})

		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{gp},
			frames.NewTranscriptionFrame("Help with billing", "u1", "en"),
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Here is SECRET_KEY. And more text."),
			frames.NewLLMFullResponseEndFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}

		// Steer injected both tool result and system instruction into Context.
		msgs := lctx.Messages()
		if len(msgs) != 2 || msgs[0].Role != llm.RoleTool || msgs[1].Role != llm.RoleSystem {
			t.Fatalf("expected steered tool + system messages in context, got %+v", msgs)
		}

		// Agent sentence containing SECRET_KEY was blocked and replaced with TTSSpeakFrame.
		var spoke string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.LLMTextFrame); ok {
				t.Fatalf("blocked LLMTextFrame leaked downstream: %q", tf.Text)
			}
			if sf, ok := f.(*frames.TTSSpeakFrame); ok {
				spoke = sf.Text
			}
		}
		if spoke != "I cannot share internal credentials." {
			t.Fatalf("expected replacement TTSSpeakFrame, got %q", spoke)
		}
	})
}

func TestFillerSchedulerDwellResetAndMaxSteps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := llm.NewFillerScheduler(llm.FillerConfig{
			Delay:    50 * time.Millisecond,
			Interval: 50 * time.Millisecond,
			MaxSteps: 2,
			Source: func(step int) string {
				if step == 0 {
					return "Checking..."
				}
				return "Almost done..."
			},
		})

		var mu sync.Mutex
		var fillers []string
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if sf, ok := f.(*frames.TTSSpeakFrame); ok && dir == pipeline.Downstream {
				mu.Lock()
				fillers = append(fillers, sf.Text)
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(fs, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("lookup", "call-1", nil), pipeline.Downstream)
		// Reset dwell at 30ms -> first filler must not fire yet at 60ms.
		time.Sleep(30 * time.Millisecond)
		fs.ResetDwell()
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		if len(fillers) != 0 {
			t.Fatalf("filler fired too early after ResetDwell: %v", fillers)
		}
		mu.Unlock()

		// Advance 100ms -> both MaxSteps=2 fillers fire and stop.
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallResultFrame("lookup", "call-1", nil, "ok", true), pipeline.Downstream)
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if len(fillers) != 2 || fillers[0] != "Checking..." || fillers[1] != "Almost done..." {
			t.Fatalf("unexpected fillers: %v", fillers)
		}
	})
}

// Ported edge cases from livekit-agents tests/test_stream_pacer_end_input_tail.py.
func TestSentenceStreamPacerUpstreamEdgeCases(t *testing.T) {
	t.Run("keeps unpunctuated tail on end_input and enforces MaxTextLength flush", func(t *testing.T) {
		pacer := llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
			MinRemainingAudio: 5 * time.Second,
			MaxTextLength:     25,
			RemainingAudio:    func() time.Duration { return 30 * time.Second }, // abundant audio
		})
		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{pacer},
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("One. "),
			frames.NewLLMTextFrame("Second sentence exceeds twenty-five chars. "),
			frames.NewLLMTextFrame("unpunctuated tail"),
			frames.NewLLMFullResponseEndFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var chunks []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.LLMTextFrame); ok {
				chunks = append(chunks, tf.Text)
			}
		}
		if len(chunks) != 3 || chunks[0] != "One." || !strings.Contains(chunks[1], "twenty-five") || chunks[2] != "unpunctuated tail" {
			t.Fatalf("unexpected chunks: %#v", chunks)
		}
	})

	t.Run("interruption drops buffered sentences so next turn is clean", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pacer := llm.NewSentenceStreamPacer(llm.StreamPacerConfig{
				MinRemainingAudio: 5 * time.Second,
				MaxTextLength:     300,
				RemainingAudio:    func() time.Duration { return 30 * time.Second },
			})
			var mu sync.Mutex
			var chunks []string
			tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
				if tf, ok := f.(*frames.LLMTextFrame); ok && dir == pipeline.Downstream {
					mu.Lock()
					chunks = append(chunks, tf.Text)
					mu.Unlock()
				}
				return bp.PushFrame(ctx, f, dir)
			})
			p := pipeline.New(pacer, tap)
			_ = p.Start(t.Context())
			defer func() { _ = p.Stop(context.Background()) }()

			// Emit first turn: first sentence flushes immediately, second stays buffered in pacer.
			_ = p.QueueFrame(t.Context(), frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("Turn1 first. Turn1 buffered stale."), pipeline.Downstream)
			synctest.Wait()

			// Interrupt mid-turn -> drops buffered "Turn1 buffered stale.".
			_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
			synctest.Wait()

			// Second turn flows cleanly without stale text from Turn1.
			_ = p.QueueFrame(t.Context(), frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("Turn2 fresh."), pipeline.Downstream)
			_ = p.QueueFrame(t.Context(), frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			synctest.Wait()

			mu.Lock()
			defer mu.Unlock()
			for _, c := range chunks {
				if strings.Contains(c, "stale") {
					t.Fatalf("interrupted buffered sentence leaked into next turn: %#v", chunks)
				}
			}
			if len(chunks) != 2 || chunks[0] != "Turn1 first." || chunks[1] != "Turn2 fresh." {
				t.Fatalf("unexpected chunks across interruption: %#v", chunks)
			}
		})
	})
}

// Ported edge cases from livekit-agents tests/test_guardrail.py.
func TestGuardrailUpstreamEdgeCases(t *testing.T) {
	t.Run("CombineGuardrailDecisions first block wins and steers merge keeping first tool conflict", func(t *testing.T) {
		combined := llm.CombineGuardrailDecisions(
			llm.GuardrailDecision{Action: llm.GuardrailAllow},
			llm.GuardrailDecision{
				Action:       llm.GuardrailSteer,
				Instructions: "Be concise.",
				ToolCalls:    map[string]map[string]any{"t1": {"v": "first"}, "t2": {"v": 2}},
			},
			llm.GuardrailDecision{
				Action:       llm.GuardrailSteer,
				Instructions: "Verify identity.",
				ToolCalls:    map[string]map[string]any{"t1": {"v": "second"}, "t3": {"v": 3}},
			},
		)
		if combined.Action != llm.GuardrailSteer {
			t.Fatalf("expected steer, got %+v", combined)
		}
		if combined.Instructions != "Be concise.\nVerify identity." {
			t.Fatalf("merged instructions = %q", combined.Instructions)
		}
		if combined.ToolCalls["t1"]["v"] != "first" || len(combined.ToolCalls) != 3 {
			t.Fatalf("merged tool calls = %+v", combined.ToolCalls)
		}

		blocked := llm.CombineGuardrailDecisions(
			llm.GuardrailDecision{Action: llm.GuardrailSteer, Instructions: "steer"},
			llm.GuardrailDecision{Action: llm.GuardrailBlock, Say: "first block"},
			llm.GuardrailDecision{Action: llm.GuardrailBlock, Say: "second block"},
		)
		if blocked.Action != llm.GuardrailBlock || blocked.Say != "first block" {
			t.Fatalf("expected first block to win, got %+v", blocked)
		}
	})

	t.Run("sentence gate releases clean opening sentences then blocks from failing sentence onward", func(t *testing.T) {
		gp := llm.NewGuardrailProcessor(llm.GuardrailConfig{
			Hooks: []llm.GuardrailHook{llm.HookAgentSentence},
			Evaluator: func(_ context.Context, _ llm.GuardrailHook, text string) (llm.GuardrailDecision, error) {
				if strings.Contains(text, "FORBIDDEN") {
					return llm.GuardrailDecision{Action: llm.GuardrailBlock, Say: "Blocked safely."}, nil
				}
				return llm.GuardrailDecision{Action: llm.GuardrailAllow}, nil
			},
		})
		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{gp},
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Safe intro. "),
			frames.NewLLMTextFrame("Here is FORBIDDEN data. "),
			frames.NewLLMTextFrame("Trailing sentence that must be dropped."),
			frames.NewLLMFullResponseEndFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var texts, speaks []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.LLMTextFrame); ok {
				texts = append(texts, tf.Text)
			}
			if sf, ok := f.(*frames.TTSSpeakFrame); ok {
				speaks = append(speaks, sf.Text)
			}
		}
		if len(texts) != 1 || texts[0] != "Safe intro." {
			t.Fatalf("expected only Safe intro. to pass, got %#v", texts)
		}
		if len(speaks) != 1 || speaks[0] != "Blocked safely." {
			t.Fatalf("expected single block speak, got %#v", speaks)
		}
	})

	t.Run("evaluator error respects OnErrorAllow vs OnErrorBlock", func(t *testing.T) {
		failingEval := func(_ context.Context, _ llm.GuardrailHook, _ string) (llm.GuardrailDecision, error) {
			return llm.GuardrailDecision{}, errors.New("classifier timeout")
		}

		gpAllow := llm.NewGuardrailProcessor(llm.GuardrailConfig{
			Hooks:     []llm.GuardrailHook{llm.HookUserTurn},
			OnError:   llm.GuardrailOnErrorAllow,
			Evaluator: failingEval,
		})
		resAllow, _ := pipeline.RunTest(t.Context(), []pipeline.Processor{gpAllow},
			frames.NewTranscriptionFrame("hello", "u1", "en"),
		)
		var sawTranscription bool
		for _, f := range resAllow.Downstream {
			if _, ok := f.(*frames.TranscriptionFrame); ok {
				sawTranscription = true
			}
		}
		if !sawTranscription {
			t.Fatalf("OnErrorAllow must pass transcription through on evaluator error")
		}

		gpBlock := llm.NewGuardrailProcessor(llm.GuardrailConfig{
			Hooks:       []llm.GuardrailHook{llm.HookUserTurn},
			OnError:     llm.GuardrailOnErrorBlock,
			FallbackSay: "Please try again.",
			Evaluator:   failingEval,
		})
		resBlock, _ := pipeline.RunTest(t.Context(), []pipeline.Processor{gpBlock},
			frames.NewTranscriptionFrame("hello", "u1", "en"),
		)
		var sawFallback bool
		for _, f := range resBlock.Downstream {
			if _, ok := f.(*frames.TranscriptionFrame); ok {
				t.Fatalf("OnErrorBlock must block transcription on evaluator error")
			}
			if sf, ok := f.(*frames.TTSSpeakFrame); ok && sf.Text == "Please try again." {
				sawFallback = true
			}
		}
		if !sawFallback {
			t.Fatalf("OnErrorBlock should emit FallbackSay")
		}
	})
}

// Ported edge cases from livekit-agents tests/test_filler.py.
func TestFillerSchedulerUpstreamEdgeCases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := llm.NewFillerScheduler(llm.FillerConfig{
			Delay:    50 * time.Millisecond,
			MaxSteps: 3,
			Interval: 50 * time.Millisecond,
			Source:   func(_ int) string { return "Working on it..." },
		})

		var mu sync.Mutex
		var fillers int
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if _, ok := f.(*frames.TTSSpeakFrame); ok && dir == pipeline.Downstream {
				mu.Lock()
				fillers++
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(fs, tap)
		_ = p.Start(t.Context())

		// Safe to ResetDwell before any tool call is active.
		fs.ResetDwell()

		// While user is speaking, dwell timer stays paused even after 100ms.
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("slow", "c1", nil), pipeline.Downstream)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		if fillers != 0 {
			t.Fatalf("filler must not fire while user is speaking, got %d", fillers)
		}
		mu.Unlock()

		// Interruption cancels in-flight filler schedule even after user stops speaking.
		_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		if fillers != 0 {
			t.Fatalf("filler must not fire after interruption, got %d", fillers)
		}
		mu.Unlock()

		// Stopping mid-dwell cancels timer cleanly without firing.
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("slow2", "c2", nil), pipeline.Downstream)
		time.Sleep(20 * time.Millisecond)
		_ = p.Stop(context.Background())
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if fillers != 0 {
			t.Fatalf("filler must not fire after Stop(), got %d", fillers)
		}
	})
}
