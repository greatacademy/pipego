package eval_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestSessionReportRedactionAndFluentAssertions(t *testing.T) {
	opts := eval.DefaultRecordingOptions()
	opts.Redaction = true
	builder := eval.NewSessionReportBuilder("sess-42", opts)

	bot := pipeline.FuncProcessor("Bot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
			_ = bp.PushFrame(ctx, frames.NewFunctionCallInProgressFrame("lookup_order", "c1", map[string]any{"q": tf.Text}), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewFunctionCallResultFrame("lookup_order", "c1", nil, "shipped", true), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
				Kind:      frames.MetricsKindLLMUsage,
				PromptTok: 40,
				ComplTok:  15,
			}), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Sent receipt to ada@example.com."), pipeline.Downstream)
			return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(bot)
	p.SetObservers([]pipeline.Observer{builder})
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewTranscriptionFrame("Call me at 415-555-1212 about my order", "u1", "en"), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	_ = p.Stop(context.Background())

	report := builder.Build()
	if report.PromptTokens != 40 || report.CompletionTokens != 15 {
		t.Fatalf("unexpected tokens: prompt=%d compl=%d", report.PromptTokens, report.CompletionTokens)
	}

	if err := eval.ExpectEvents(report.Events).
		NextMessage("user", "[REDACTED_PHONE]").
		NextToolCall("lookup_order").
		NextToolResult("lookup_order").
		NextMessage("assistant", "[REDACTED_EMAIL]").
		NoMoreEvents().
		Err(); err != nil {
		t.Fatalf("fluent assertion failed: %v", err)
	}

	var buf bytes.Buffer
	if err := report.WriteJSON(&buf); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if strings.Contains(buf.String(), "ada@example.com") || strings.Contains(buf.String(), "415-555-1212") {
		t.Fatalf("PII leaked into SessionReport JSON: %s", buf.String())
	}
}
