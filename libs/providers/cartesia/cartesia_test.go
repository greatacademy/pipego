package cartesia_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/cartesia"
)

func TestCartesiaStreamingTTS(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		chunk, _ := json.Marshal(map[string]any{
			"type": "chunk",
			"data": base64.StdEncoding.EncodeToString([]byte{10, 20, 30, 40}),
		})
		_ = conn.Write(r.Context(), ws.MessageText, chunk)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	tts := cartesia.NewTTSService(cartesia.TTSConfig{APIKey: "c-key", VoiceID: "v1", URL: wsURL})

	got := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			got <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(tts, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello cartesia"), pipeline.Downstream)

	select {
	case audioOut := <-got:
		if len(audioOut) != 4 || audioOut[0] != 10 {
			t.Fatalf("unexpected audio: %v", audioOut)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cartesia TTS audio")
	}
}

// source: tests/test_websocket_tts_keepalive.py
func TestCartesiaInterruptionCancelsContext(t *testing.T) {
	cancelSeen := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) == nil {
				if c, ok := msg["cancel"].(bool); ok && c {
					if id, ok := msg["context_id"].(string); ok {
						cancelSeen <- id
					}
					return
				}
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	tts := cartesia.NewTTSService(cartesia.TTSConfig{
		APIKey:            "c-key",
		VoiceID:           "v1",
		URL:               wsURL,
		KeepaliveInterval: 20 * time.Millisecond,
		ReconnectBackoff:  10 * time.Millisecond,
	})

	p := pipeline.New(tts)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)

	select {
	case id := <-cancelSeen:
		if id == "" {
			t.Fatalf("expected non-empty cancelled context_id")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cartesia cancel message")
	}
}
