package llm_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestAggregatorPairAndToolExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are helpful."})
		lctx.RegisterTool(llm.Tool{
			Schema: llm.ToolSchema{Name: "get_time", Description: "Return current time"},
			Handler: func(_ context.Context, _ map[string]any) (any, error) {
				return map[string]string{"time": "12:00"}, nil
			},
		})

		pair := llm.NewAggregatorPair(lctx)

		mockLLM := pipeline.FuncProcessor("MockLLM", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if _, ok := f.(*llm.ContextFrame); ok && dir == pipeline.Downstream {
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Hello "), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("world!"), pipeline.Downstream)
				return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		_, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{pair.User, mockLLM, pair.Assistant},
			frames.NewUserStartedSpeakingFrame(),
			frames.NewTranscriptionFrame("Hi there", "u1", "en"),
			frames.NewUserStoppedSpeakingFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}

		msgs := lctx.Messages()
		if len(msgs) != 3 {
			t.Fatalf("expected 3 messages (system, user, assistant), got = %+v", msgs)
		}
		if msgs[1].Role != llm.RoleUser || msgs[1].Content != "Hi there" {
			t.Fatalf("unexpected user message: %+v", msgs[1])
		}
		if msgs[2].Role != llm.RoleAssistant || msgs[2].Content != "Hello world!" {
			t.Fatalf("unexpected assistant message: %+v", msgs[2])
		}

		res, err := lctx.InvokeTool(t.Context(), "get_time", nil)
		if err != nil {
			t.Fatalf("InvokeTool: %v", err)
		}
		if got := llm.FormatToolResult(res); got != `{"time":"12:00"}` {
			t.Fatalf("FormatToolResult: got = %q", got)
		}
	})
}
