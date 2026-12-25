package elevenlabs_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/elevenlabs"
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

func TestElevenLabsTTSLanguageAndRealtimeSTT(t *testing.T) {
	tts := elevenlabs.NewTTSService(elevenlabs.TTSConfig{
		APIKey:   "el-key",
		VoiceID:  "v1",
		Language: "zh",
	})
	tu, err := url.Parse(tts.EndpointURL())
	if err != nil {
		t.Fatalf("parse TTS URL: %v", err)
	}
	if got := tu.Query().Get("language_code"); got != "zh" {
		t.Fatalf("tts language_code = %q, want zh", got)
	}

	sttURLCheck := elevenlabs.NewSTTService(elevenlabs.STTConfig{
		APIKey:   "el-key",
		Model:    "scribe_v2_realtime",
		Language: "zh",
		Keyterms: []string{"盗梦空间", "Nolan"},
	})
	su, err := url.Parse(sttURLCheck.EndpointURL())
	if err != nil {
		t.Fatalf("parse STT URL: %v", err)
	}
	if got := su.Query().Get("model_id"); got != "scribe_v2_realtime" {
		t.Fatalf("model_id = %q, want scribe_v2_realtime", got)
	}
	if got := su.Query().Get("language_code"); got != "zh" {
		t.Fatalf("language_code = %q, want zh", got)
	}
	if got := su.Query()["keyterms"]; len(got) != 2 || got[0] != "盗梦空间" {
		t.Fatalf("keyterms = %#v", got)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("xi-api-key") != "el-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		_, data, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var chunk map[string]any
		if json.Unmarshal(data, &chunk) != nil || chunk["message_type"] != "input_audio_chunk" {
			return
		}
		partial, _ := json.Marshal(map[string]any{"message_type": "partial_transcript", "text": "暂停", "language_code": "zh"})
		committed, _ := json.Marshal(map[string]any{"message_type": "committed_transcript", "text": "暂停一下", "language_code": "zh"})
		_ = conn.Write(r.Context(), ws.MessageText, partial)
		_ = conn.Write(r.Context(), ws.MessageText, committed)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	stt := elevenlabs.NewSTTService(elevenlabs.STTConfig{
		APIKey:   "el-key",
		Language: "zh",
		URL:      "ws" + strings.TrimPrefix(srv.URL, "http"),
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

	p := pipeline.New(stt, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("STT Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()
	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1), pipeline.Downstream)

	select {
	case txt := <-interims:
		if txt != "暂停" {
			t.Fatalf("interim = %q, want 暂停", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ElevenLabs interim transcript")
	}
	select {
	case txt := <-finals:
		if txt != "暂停一下" {
			t.Fatalf("final = %q, want 暂停一下", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ElevenLabs committed transcript")
	}
}
