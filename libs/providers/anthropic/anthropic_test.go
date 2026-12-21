package anthropic_test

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
	"github.com/greatacademy/pipego/libs/providers/anthropic"
)

func TestAnthropicStreaming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/messages" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Claude "}}`)
		_, _ = fmt.Fprintln(w, `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"rocks"}}`)
	}))
	defer srv.Close()

	lctx := llm.NewContext(
		llm.Message{Role: llm.RoleSystem, Content: "Be brief."},
		llm.Message{Role: llm.RoleUser, Content: "hi"},
	)

	svc := anthropic.NewLLMService(anthropic.Config{APIKey: "k", BaseURL: srv.URL})
	done := make(chan string, 1)
	var buf strings.Builder
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		switch v := f.(type) {
		case *frames.LLMTextFrame:
			buf.WriteString(v.Text)
		case *frames.LLMFullResponseEndFrame:
			done <- buf.String()
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(svc, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), llm.NewContextFrame(lctx), pipeline.Downstream)

	select {
	case got := <-done:
		if got != "Claude rocks" {
			t.Fatalf("got = %q, want = %q", got, "Claude rocks")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Anthropic completion")
	}
}
