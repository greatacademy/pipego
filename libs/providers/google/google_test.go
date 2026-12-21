package google_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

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

// source: tests/test_gemini_live.py
func TestGoogleGeminiLiveWebSocket(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		// Read setup + realtime audio chunk.
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		resp, _ := json.Marshal(map[string]any{
			"serverContent": map[string]any{
				"modelTurn": map[string]any{
					"parts": []map[string]any{{
						"inlineData": map[string]any{
							"mimeType": "audio/pcm;rate=24000",
							"data":     base64.StdEncoding.EncodeToString([]byte{7, 8, 9, 10}),
						},
					}},
				},
			},
		})
		_ = conn.Write(r.Context(), ws.MessageText, resp)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	live := google.NewLiveService(google.LiveConfig{APIKey: "k", URL: wsURL})

	got := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			got <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(live, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame([]byte{1, 2, 3, 4}, 16000, 1), pipeline.Downstream)

	select {
	case out := <-got:
		if len(out) != 4 || out[0] != 7 {
			t.Fatalf("unexpected gemini live audio: %v", out)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Gemini Live audio")
	}
}

func TestGoogleGeminiToolCalling(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup_stock","args":{"symbol":"GOOG"}}}]}}]}`)
	}))
	defer srv.Close()

	lctx := llm.NewContext(llm.Message{Role: llm.RoleUser, Content: "price?"})
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{Name: "lookup_stock"},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"symbol": args["symbol"], "price": 195}, nil
		},
	})

	svc := google.NewLLMService(google.Config{APIKey: "k", BaseURL: srv.URL})
	gotResult := make(chan *frames.FunctionCallResultFrame, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if rf, ok := f.(*frames.FunctionCallResultFrame); ok {
			gotResult <- rf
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
	case rf := <-gotResult:
		if rf.FunctionName != "lookup_stock" {
			t.Fatalf("unexpected tool call result: %+v", rf)
		}
		m, ok := rf.Result.(map[string]any)
		if !ok || m["symbol"] != "GOOG" {
			t.Fatalf("unexpected result payload: %#v", rf.Result)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Gemini tool call result")
	}
}
