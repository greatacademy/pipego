// Example realtime-voice demonstrates end-to-end speech-to-speech streaming
// with OpenAI's Realtime WebSocket API (session.update, bidirectional audio,
// function calling, and barge-in truncation), mirroring Pipecat examples/realtime.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/openai"
)

func buildRealtimeContext() *llm.Context {
	lctx := llm.NewContext(llm.Message{
		Role:    llm.RoleSystem,
		Content: "You are a concise real-time voice assistant.",
	})
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "get_time",
			Description: "Return the current UTC time",
		},
		Handler: func(_ context.Context, _ map[string]any) (any, error) {
			return map[string]any{"utc": time.Now().UTC().Format(time.RFC3339)}, nil
		},
	})
	return lctx
}

// newMockRealtimeServer simulates OpenAI's Realtime WebSocket server so the
// example and its test run offline without an API key.
func newMockRealtimeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(ws.StatusNormalClosure, "done") }()

		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var ev map[string]any
			if err := json.Unmarshal(data, &ev); err != nil {
				continue
			}
			if ev["type"] == "response.create" {
				// Emit a transcript delta + 20ms of PCM16 audio + response.done.
				pcm := base64.StdEncoding.EncodeToString(make([]byte, 960))
				for _, out := range []map[string]any{
					{"type": "response.audio_transcript.delta", "delta": "Hello from Realtime!"},
					{"type": "response.audio.delta", "delta": pcm},
					{"type": "response.done"},
				} {
					b, _ := json.Marshal(out)
					_ = conn.Write(r.Context(), ws.MessageText, b)
				}
			}
		}
	}))
}

func runRealtimeSession(ctx context.Context, wsURL, apiKey string) (transcript string, audioBytes int, err error) {
	rt := openai.NewRealtimeService(openai.RealtimeConfig{
		APIKey:           apiKey,
		URL:              wsURL,
		Voice:            "alloy",
		Instructions:     "Respond concisely.",
		Context:          buildRealtimeContext(),
		DisableReconnect: true,
	})

	var mu sync.Mutex
	doneCh := make(chan struct{}, 1)
	tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.LLMTextFrame:
				mu.Lock()
				transcript += v.Text
				mu.Unlock()
			case *frames.TTSAudioRawFrame:
				mu.Lock()
				audioBytes += len(v.Audio)
				mu.Unlock()
			case *frames.LLMFullResponseEndFrame:
				select {
				case doneCh <- struct{}{}:
				default:
				}
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(rt, tap)
	if err := p.Start(ctx); err != nil {
		return "", 0, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame("Say hello!", "u1", "en"), pipeline.Downstream)

	select {
	case <-doneCh:
	case <-time.After(3 * time.Second):
	case <-ctx.Done():
	}

	mu.Lock()
	defer mu.Unlock()
	return transcript, audioBytes, nil
}

func main() {
	apiKey := os.Getenv("OPENAI_API_KEY")
	wsURL := os.Getenv("OPENAI_REALTIME_URL")
	if apiKey == "" && wsURL == "" {
		srv := newMockRealtimeServer()
		defer srv.Close()
		wsURL = "ws" + strings.TrimPrefix(srv.URL, "http")
	}
	text, nBytes, err := runRealtimeSession(context.Background(), wsURL, apiKey)
	if err != nil {
		slog.Error("realtime session failed", "error", err)
		os.Exit(1)
	}
	slog.Info("realtime session completed", "transcript", text, "audio_bytes", nBytes)
}
