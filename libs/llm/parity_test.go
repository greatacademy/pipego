package llm_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_context_aggregators_universal.py
func TestAssistantAggregatorCommitsPartialResponseOnInterruption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lctx := llm.NewContext()
		pair := llm.NewAggregatorPair(lctx)

		p := pipeline.New(pair.Assistant)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("Partial "), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("reply"), pipeline.Downstream)
		// Wait until AssistantAggregator has buffered the partial tokens before barge-in arrives.
		synctest.Wait()

		_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		msgs := lctx.Messages()
		if len(msgs) != 1 || msgs[0].Role != llm.RoleAssistant || msgs[0].Content != "Partial reply" {
			t.Fatalf("expected partial assistant message committed on interruption, got = %+v", msgs)
		}
	})
}

// source: tests/test_aggregators.py
func TestUserAggregatorToolResultRunLLMFlag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lctx := llm.NewContext()
		ua := llm.NewUserAggregator(lctx)

		res, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{ua},
			frames.NewFunctionCallResultFrame("lookup", "tc-1", nil, "val1", false),
			frames.NewFunctionCallResultFrame("lookup", "tc-2", nil, "val2", true),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}

		var ctxFrames int
		for _, f := range res.Downstream {
			if _, ok := f.(*llm.ContextFrame); ok {
				ctxFrames++
			}
		}
		if ctxFrames != 1 {
			t.Fatalf("expected exactly 1 ContextFrame (only for RunLLM=true), got = %d", ctxFrames)
		}
		if got := len(lctx.Messages()); got != 2 {
			t.Fatalf("expected 2 RoleTool messages in context, got = %d", got)
		}
	})
}

// source: tests/test_context_summarization.py
func TestContextSummarizationPreservesSystemAndRecentMessages(t *testing.T) {
	lctx := llm.NewContext(
		llm.Message{Role: llm.RoleSystem, Content: "You are PipeGo."},
		llm.Message{Role: llm.RoleUser, Content: "m1"},
		llm.Message{Role: llm.RoleAssistant, Content: "r1"},
		llm.Message{Role: llm.RoleUser, Content: "m2"},
		llm.Message{Role: llm.RoleAssistant, Content: "r2"},
		llm.Message{Role: llm.RoleUser, Content: "latest"},
	)

	summarized, err := lctx.Summarize(t.Context(), 4, 2, func(_ context.Context, old []llm.Message) (string, error) {
		if len(old) != 3 {
			t.Fatalf("expected 3 older messages to summarize, got %d", len(old))
		}
		return "User asked m1 and m2.", nil
	})
	if err != nil || !summarized {
		t.Fatalf("Summarize: summarized=%v err=%v", summarized, err)
	}
	msgs := lctx.Messages()
	// Expected: [system prompt, summary, r2, latest]
	if len(msgs) != 4 || msgs[0].Content != "You are PipeGo." || msgs[3].Content != "latest" {
		t.Fatalf("unexpected summarized messages: %+v", msgs)
	}
}
