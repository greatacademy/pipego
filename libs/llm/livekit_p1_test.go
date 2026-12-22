package llm_test

import (
	"context"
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
