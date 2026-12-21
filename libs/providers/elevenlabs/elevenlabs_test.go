package elevenlabs_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/elevenlabs"
)

func TestElevenLabsStreamingTTS(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		// Read BOS + text frame.
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		msg, _ := json.Marshal(map[string]any{
			"audio": base64.StdEncoding.EncodeToString([]byte{5, 6, 7, 8}),
		})
		_ = conn.Write(r.Context(), ws.MessageText, msg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	tts := elevenlabs.NewTTSService(elevenlabs.TTSConfig{APIKey: "el-key", VoiceID: "v1", URL: wsURL})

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

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello elevenlabs"), pipeline.Downstream)

	select {
	case out := <-got:
		if len(out) != 4 || out[0] != 5 {
			t.Fatalf("unexpected audio: %v", out)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ElevenLabs TTS audio")
	}
}

func TestElevenLabsReconnectOnInterruption(t *testing.T) {
	var connCount atomic.Int32
	reconnected := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		// Read BOS.
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		if connCount.Add(1) >= 2 {
			select {
			case reconnected <- struct{}{}:
			default:
			}
		}
		for {
			if _, _, err := conn.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	tts := elevenlabs.NewTTSService(elevenlabs.TTSConfig{
		APIKey:            "el-key",
		VoiceID:           "v1",
		URL:               wsURL,
		KeepaliveInterval: 50 * time.Millisecond,
		ReconnectBackoff:  10 * time.Millisecond,
	})

	p := pipeline.New(tts)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)

	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ElevenLabs reconnect after interruption (conns=%d)", connCount.Load())
	}
}
