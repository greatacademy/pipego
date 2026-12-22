package azure_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/azure"
)

func TestAzureVoiceLiveRealtimeSessionAudioAndTools(t *testing.T) {
	var mu sync.Mutex
	var gotAPIKey string
	var gotPath, gotQuery string
	var receivedEvents []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAPIKey = r.Header.Get("api-key")
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		mu.Unlock()

		c, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(ws.StatusNormalClosure, "done") }()

		ctx := r.Context()
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			mu.Lock()
			receivedEvents = append(receivedEvents, msg)
			mu.Unlock()

			switch msg["type"] {
			case "session.update":
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"session.updated"}`))
			case "input_audio_buffer.append":
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"input_audio_buffer.speech_started"}`))
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"conversation.item.input_audio_transcription.completed","transcript":"check status"}`))
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"response.created"}`))
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"response.function_call_arguments.done","call_id":"call_1","name":"status","arguments":"{\"service\":\"api\"}"}`))
			case "response.create":
				pcmB64 := base64.StdEncoding.EncodeToString([]byte{1, 2, 3, 4})
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"response.audio.delta","delta":"`+pcmB64+`"}`))
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"response.audio_transcript.delta","delta":"All systems green."}`))
				_ = c.Write(ctx, ws.MessageText, []byte(`{"type":"response.done","response":{"usage":{"input_tokens":12,"output_tokens":6}}}`))
			}
		}
	}))
	defer srv.Close()

	lctx := llm.NewContext()
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{Name: "status", Description: "Check service status"},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"service": args["service"], "ok": true}, nil
		},
	})

	svc, err := azure.NewVoiceLiveService(azure.VoiceLiveConfig{
		Endpoint:         srv.URL,
		APIKey:           "az-secret-key",
		Model:            "gpt-4o-realtime-preview",
		Instructions:     "Speak concisely.",
		Context:          lctx,
		DisableReconnect: true,
	})
	if err != nil {
		t.Fatalf("NewVoiceLiveService: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h, err := pipeline.NewHarness(ctx, svc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	// Push input audio frame to trigger speech_started, transcription, tool call, and audio/text response.
	_ = h.Push(ctx, frames.NewInputAudioRawFrame([]byte{10, 20, 30, 40}, 24000, 1))

	var gotAudio, gotTranscript, gotText, gotToolRes, gotUsage bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, f := range h.Downstream() {
			switch v := f.(type) {
			case *frames.TTSAudioRawFrame:
				if len(v.Audio) == 4 && v.SampleRate == 24000 {
					gotAudio = true
				}
			case *frames.TranscriptionFrame:
				if v.Text == "check status" {
					gotTranscript = true
				}
			case *frames.LLMTextFrame:
				if v.Text == "All systems green." {
					gotText = true
				}
			case *frames.FunctionCallResultFrame:
				if v.FunctionName == "status" && v.ToolCallID == "call_1" {
					gotToolRes = true
				}
			case *frames.MetricsFrame:
				for _, md := range v.Data {
					if md.Kind == frames.MetricsKindLLMUsage && md.PromptTok == 12 {
						gotUsage = true
					}
				}
			}
		}
		if gotAudio && gotTranscript && gotText && gotToolRes && gotUsage {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if !gotAudio || !gotTranscript || !gotText || !gotToolRes || !gotUsage {
		t.Fatalf("missing expected outputs: audio=%v transcript=%v text=%v tool=%v usage=%v", gotAudio, gotTranscript, gotText, gotToolRes, gotUsage)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotAPIKey != "az-secret-key" || gotPath != "/voice-live/realtime" || !strings.Contains(gotQuery, "api-version=2025-10-01") {
		t.Fatalf("unexpected handshake: apiKey=%q path=%q query=%q", gotAPIKey, gotPath, gotQuery)
	}
	if len(receivedEvents) == 0 || receivedEvents[0]["type"] != "session.update" {
		t.Fatalf("expected initial session.update, got %+v", receivedEvents)
	}
	sess := receivedEvents[0]["session"].(map[string]any)
	td := sess["turn_detection"].(map[string]any)
	nr := sess["input_audio_noise_reduction"].(map[string]any)
	ec := sess["input_audio_echo_cancellation"].(map[string]any)
	if td["type"] != "azure_semantic_vad" || nr["type"] != "azure_deep_noise_suppression" || ec["type"] != "server_echo_cancellation" {
		t.Fatalf("unexpected Azure Voice Live defaults in session.update: td=%v nr=%v ec=%v", td, nr, ec)
	}
}
