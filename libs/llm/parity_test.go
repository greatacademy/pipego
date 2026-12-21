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
