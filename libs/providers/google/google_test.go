package google_test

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
	"github.com/greatacademy/pipego/libs/providers/google"
)

func TestGoogleGeminiStreaming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"candidates":[{"content":{"parts":[{"text":"Gemini "}]}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"candidates":[{"content":{"parts":[{"text":"fast!"}]}}]}`)
	}))
	defer srv.Close()

	lctx := llm.NewContext(llm.Message{Role: llm.RoleUser, Content: "hello"})
	svc := google.NewLLMService(google.Config{APIKey: "k", BaseURL: srv.URL})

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
		if got != "Gemini fast!" {
			t.Fatalf("got = %q, want = %q", got, "Gemini fast!")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Gemini completion")
	}
}
