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

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/cartesia"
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

func TestCartesiaTTSLanguageAndStreamingSTT(t *testing.T) {
	// 1. Verify Cartesia STT keyterms gating: ink-whisper ignores, ink-2 encodes with %20.
	whisper := cartesia.NewSTTService(cartesia.STTConfig{
		APIKey:   "c-key",
		Model:    "ink-whisper",
		Language: "zh",
		Keyterms: []string{"Christopher Nolan"},
	})
	if strings.Contains(whisper.EndpointURL(), "keyterm=") {
		t.Fatalf("ink-whisper should ignore keyterms, got %s", whisper.EndpointURL())
	}

	ink2 := cartesia.NewSTTService(cartesia.STTConfig{
		APIKey:   "c-key",
		Model:    "ink-2",
		Language: "zh",
		Keyterms: []string{"Christopher Nolan", "盗梦空间"},
	})
	if !strings.Contains(ink2.EndpointURL(), "keyterm=Christopher%20Nolan") {
		t.Fatalf("expected %%20-encoded keyterm on ink-2, got %s", ink2.EndpointURL())
	}

	// 2. Verify Cartesia TTS forwards Language in WebSocket JSON payload.
	gotLang := make(chan string, 1)
	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		_, data, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var req map[string]any
		if json.Unmarshal(data, &req) == nil {
			if lang, ok := req["language"].(string); ok {
				gotLang <- lang
			}
		}
	}))
	defer ttsSrv.Close()

	tts := cartesia.NewTTSService(cartesia.TTSConfig{
		APIKey:   "c-key",
		VoiceID:  "v1",
		Language: "zh",
		URL:      "ws" + strings.TrimPrefix(ttsSrv.URL, "http"),
	})
	tp := pipeline.New(tts)
	if err := tp.Start(t.Context()); err != nil {
		t.Fatalf("TTS Start: %v", err)
	}
	_ = tp.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("你好"), pipeline.Downstream)
	select {
	case lang := <-gotLang:
		if lang != "zh" {
			t.Fatalf("tts language = %q, want zh", lang)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cartesia TTS language payload")
	}
	_ = tp.Stop(context.Background())

	// 3. Verify Cartesia WebSocket streaming STT emits interim and final transcripts.
	sttSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "c-key" || r.Header.Get("Cartesia-Version") == "" {
			http.Error(w, "missing auth/version headers", http.StatusUnauthorized)
			return
		}
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		typ, audio, err := conn.Read(r.Context())
		if err != nil || typ != ws.MessageBinary || len(audio) == 0 {
			return
		}
		interim, _ := json.Marshal(map[string]any{"type": "transcript", "text": "播放", "is_final": false, "language": "zh"})
		finalMsg, _ := json.Marshal(map[string]any{"type": "transcript", "text": "播放盗梦空间", "is_final": true, "language": "zh"})
		_ = conn.Write(r.Context(), ws.MessageText, interim)
		_ = conn.Write(r.Context(), ws.MessageText, finalMsg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer sttSrv.Close()

	stt := cartesia.NewSTTService(cartesia.STTConfig{
		APIKey:   "c-key",
		Language: "zh",
		URL:      "ws" + strings.TrimPrefix(sttSrv.URL, "http"),
	})
	interims := make(chan string, 1)
	finals := make(chan string, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		switch tf := f.(type) {
		case *frames.InterimTranscriptionFrame:
			interims <- tf.Text
		case *frames.TranscriptionFrame:
			finals <- tf.Text
		}
		return bp.PushFrame(ctx, f, dir)
	})
	sp := pipeline.New(stt, sink)
	if err := sp.Start(t.Context()); err != nil {
		t.Fatalf("STT Start: %v", err)
	}
	defer func() { _ = sp.Stop(context.Background()) }()
	_ = sp.QueueFrame(t.Context(), frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1), pipeline.Downstream)

	select {
	case txt := <-interims:
		if txt != "播放" {
			t.Fatalf("interim = %q, want 播放", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cartesia interim transcript")
	}
	select {
	case txt := <-finals:
		if txt != "播放盗梦空间" {
			t.Fatalf("final = %q, want 播放盗梦空间", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cartesia final transcript")
	}
}
