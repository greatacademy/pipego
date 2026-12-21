package openai_test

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
	"github.com/greatacademy/pipego/libs/providers/openai"
)

func TestOpenAILLMStreamingAndToolCall(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"Hello "}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"content":"PipeGo!"}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"ping","arguments":"{\"x\":1}"}}]}}]}`)
		_, _ = fmt.Fprintln(w, `data: [DONE]`)
	}))
	defer srv.Close()

	lctx := llm.NewContext(llm.Message{Role: llm.RoleUser, Content: "hi"})
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{Name: "ping", Description: "ping tool"},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"pong": args["x"]}, nil
		},
	})

	svc := openai.NewLLMService(openai.LLMConfig{
		APIKey:  "test-key",
		BaseURL: srv.URL,
	})

	gotText := make(chan string, 4)
	gotTool := make(chan *frames.FunctionCallResultFrame, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		switch v := f.(type) {
		case *frames.LLMTextFrame:
			gotText <- v.Text
		case *frames.FunctionCallResultFrame:
			gotTool <- v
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
	case res := <-gotTool:
		if res.FunctionName != "ping" || res.ToolCallID != "call_1" {
			t.Fatalf("unexpected tool result: %+v", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for tool call result")
	}

	var combined strings.Builder
	for len(gotText) > 0 {
		combined.WriteString(<-gotText)
	}
	if combined.String() != "Hello PipeGo!" {
		t.Fatalf("got = %q, want = %q", combined.String(), "Hello PipeGo!")
	}
}

func TestOpenAITTSStreaming(t *testing.T) {
	pcmData := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/audio/speech" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(pcmData)
	}))
	defer srv.Close()

	tts := openai.NewTTSService(openai.TTSConfig{BaseURL: srv.URL})
	gotAudio := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			gotAudio <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(tts, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello"), pipeline.Downstream)

	select {
	case audioOut := <-gotAudio:
		if len(audioOut) != len(pcmData) {
			t.Fatalf("got %d bytes, want %d", len(audioOut), len(pcmData))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for TTS audio")
	}
}

func TestOpenAIRealtimeWebSocket(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		_, _, err = conn.Read(r.Context())
		if err != nil {
			return
		}
		resp, _ := json.Marshal(map[string]any{
			"type":  "response.audio.delta",
			"delta": base64.StdEncoding.EncodeToString([]byte{9, 8, 7, 6}),
		})
		_ = conn.Write(r.Context(), ws.MessageText, resp)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	rt := openai.NewRealtimeService(openai.RealtimeConfig{URL: wsURL})

	gotAudio := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			gotAudio <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(rt, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame([]byte{1, 2, 3, 4}, 24000, 1), pipeline.Downstream)

	select {
	case out := <-gotAudio:
		if len(out) != 4 || out[0] != 9 {
			t.Fatalf("unexpected realtime audio: %v", out)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for realtime audio")
	}
}
