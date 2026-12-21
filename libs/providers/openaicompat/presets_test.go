package openaicompat_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/openai"
	"github.com/greatacademy/pipego/libs/providers/openaicompat"
)

// source: tests/test_ollama_llm.py, test_mistral_llm.py, test_cerebras_llm.py,
// test_openai_compatible_extra_body.py, test_openai_compatible_token_usage.py
func TestOpenAICompatiblePresetsReasoningAndUsage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"reasoning_content":"step 1"}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"Answer 42"}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":8,"total_tokens":20}}`)
		_, _ = fmt.Fprintln(w, `data: [DONE]`)
	}))
	defer srv.Close()

	svc := openaicompat.NewDeepSeek(openai.LLMConfig{
		APIKey:    "test-key",
		BaseURL:   srv.URL,
		ExtraBody: map[string]any{"temperature": 0.2},
	})

	var thought, text string
	var tokens int
	done := make(chan struct{}, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		switch v := f.(type) {
		case *frames.LLMThoughtFrame:
			thought += v.Text
		case *frames.LLMTextFrame:
			text += v.Text
		case *frames.MetricsFrame:
			for _, d := range v.Data {
				if d.Kind == frames.MetricsKindLLMUsage {
					tokens = d.PromptTok + d.ComplTok
				}
			}
		case *frames.LLMFullResponseEndFrame:
			done <- struct{}{}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(svc, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	lctx := llm.NewContext(llm.Message{Role: llm.RoleUser, Content: "hi"})
	_ = p.QueueFrame(t.Context(), llm.NewContextFrame(lctx), pipeline.Downstream)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for completion")
	}
	if thought != "step 1" || strings.TrimSpace(text) != "Answer 42" || tokens != 20 {
		t.Fatalf("thought=%q text=%q tokens=%d", thought, text, tokens)
	}
}
