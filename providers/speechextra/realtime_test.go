package speechextra_test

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
	"github.com/greatacademy/pipego/providers/speechextra"
)

func TestSonioxRealtimeSTT(t *testing.T) {
	cfgReceived := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sx-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")

		// 1. Read initial config JSON.
		_, cfgBytes, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var cfg map[string]any
		_ = json.Unmarshal(cfgBytes, &cfg)
		cfgReceived <- cfg

		// 2. Read audio binary chunk.
		typ, audio, err := conn.Read(r.Context())
		if err != nil || typ != ws.MessageBinary || len(audio) == 0 {
			return
		}

		// 3. Emit non-final interim tokens, then final tokens + <end>.
		interim, _ := json.Marshal(map[string]any{
			"tokens": []map[string]any{
				{"text": "播放", "is_final": true, "language": "zh"},
				{"text": "盗梦", "is_final": false, "language": "zh"},
			},
		})
		_ = conn.Write(r.Context(), ws.MessageText, interim)

		finalMsg, _ := json.Marshal(map[string]any{
			"tokens": []map[string]any{
				{"text": "盗梦空间", "is_final": true, "language": "zh"},
				{"text": "<end>", "is_final": true},
			},
		})
		_ = conn.Write(r.Context(), ws.MessageText, finalMsg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	stt := speechextra.NewSonioxRealtimeSTT(speechextra.SonioxRealtimeSTTConfig{
		APIKey:        "sx-key",
		Model:         "stt-rt-v5",
		LanguageHints: []string{"zh", "en"},
		ContextTerms:  []string{"盗梦空间", "诺兰"},
		URL:           "ws" + strings.TrimPrefix(srv.URL, "http"),
	})

	interims := make(chan string, 2)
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
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1), pipeline.Downstream)

	select {
	case cfg := <-cfgReceived:
		if cfg["model"] != "stt-rt-v5" {
			t.Fatalf("model = %v, want stt-rt-v5", cfg["model"])
		}
		ctxObj, _ := cfg["context"].(map[string]any)
		terms, _ := ctxObj["terms"].([]any)
		if len(terms) != 2 || terms[0] != "盗梦空间" {
			t.Fatalf("context.terms = %#v", ctxObj)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox STT config")
	}

	select {
	case txt := <-interims:
		if txt != "播放盗梦" {
			t.Fatalf("interim = %q, want 播放盗梦", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox interim")
	}

	select {
	case txt := <-finals:
		if txt != "播放盗梦空间" {
			t.Fatalf("final = %q, want 播放盗梦空间", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox final")
	}
}

func TestSonioxRealtimeTTSAndInterruption(t *testing.T) {
	cfgReceived := make(chan map[string]any, 1)
	textReceived := make(chan map[string]any, 1)
	cancelReceived := make(chan string, 1)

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
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			if _, ok := msg["voice"]; ok {
				cfgReceived <- msg
				continue
			}
			if c, ok := msg["cancel"].(bool); ok && c {
				cancelReceived <- msg["stream_id"].(string)
				return
			}
			if _, ok := msg["text"]; ok {
				textReceived <- msg
				audioMsg, _ := json.Marshal(map[string]any{
					"stream_id": msg["stream_id"],
					"audio":     base64.StdEncoding.EncodeToString([]byte{7, 8, 9, 10}),
				})
				_ = conn.Write(r.Context(), ws.MessageText, audioMsg)
				doneMsg, _ := json.Marshal(map[string]any{
					"stream_id":  msg["stream_id"],
					"terminated": true,
				})
				_ = conn.Write(r.Context(), ws.MessageText, doneMsg)
			}
		}
	}))
	defer srv.Close()

	tts := speechextra.NewSonioxTTS(speechextra.SonioxTTSConfig{
		APIKey:        "sx-key",
		Language:      "zh",
		TextTransform: func(s string) string { return "[" + s + "]" },
		URL:           "ws" + strings.TrimPrefix(srv.URL, "http"),
	})
	audioCh := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			audioCh <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(tts, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("你好世界。"), pipeline.Downstream)

	select {
	case cfg := <-cfgReceived:
		if cfg["model"] != "tts-rt-v2" || cfg["voice"] != "Bryce" || cfg["language"] != "zh" {
			t.Fatalf("unexpected Soniox TTS config: %#v", cfg)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox TTS config")
	}

	select {
	case msg := <-textReceived:
		if msg["text"] != "[你好世界。]" {
			t.Fatalf("transformed text = %v", msg["text"])
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox TTS text")
	}

	select {
	case pcm := <-audioCh:
		if len(pcm) != 4 || pcm[0] != 7 {
			t.Fatalf("unexpected PCM: %v", pcm)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox TTS audio")
	}

	// Trigger interruption on active stream.
	_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
	select {
	case sid := <-cancelReceived:
		if sid == "" {
			t.Fatalf("expected non-empty cancelled stream_id")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Soniox TTS cancel")
	}
}

func TestSpeechmaticsRealtimeSTT(t *testing.T) {
	startReceived := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")

		_, startBytes, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var startMsg map[string]any
		_ = json.Unmarshal(startBytes, &startMsg)
		startReceived <- startMsg

		typ, audio, err := conn.Read(r.Context())
		if err != nil || typ != ws.MessageBinary || len(audio) == 0 {
			return
		}

		partial, _ := json.Marshal(map[string]any{
			"message":  "AddPartialTranscript",
			"metadata": map[string]any{"transcript": "play"},
		})
		finalMsg, _ := json.Marshal(map[string]any{
			"message":  "AddTranscript",
			"metadata": map[string]any{"transcript": "play Inception"},
		})
		_ = conn.Write(r.Context(), ws.MessageText, partial)
		_ = conn.Write(r.Context(), ws.MessageText, finalMsg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	stt := speechextra.NewSpeechmaticsRealtimeSTT(speechextra.SpeechmaticsRealtimeSTTConfig{
		APIKey:          "sm-key",
		Language:        "en",
		AdditionalVocab: []string{"Inception", "Nolan"},
		URL:             "ws" + strings.TrimPrefix(srv.URL, "http"),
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
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame(make([]byte, 320), 16000, 1), pipeline.Downstream)

	select {
	case msg := <-startReceived:
		if msg["message"] != "StartRecognition" {
			t.Fatalf("message = %v, want StartRecognition", msg["message"])
		}
		txCfg, _ := msg["transcription_config"].(map[string]any)
		vocab, _ := txCfg["additional_vocab"].([]any)
		if len(vocab) != 2 {
			t.Fatalf("additional_vocab = %#v, want 2 entries", vocab)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Speechmatics StartRecognition")
	}

	select {
	case txt := <-interims:
		if txt != "play" {
			t.Fatalf("interim = %q, want play", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Speechmatics partial")
	}

	select {
	case txt := <-finals:
		if txt != "play Inception" {
			t.Fatalf("final = %q, want play Inception", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Speechmatics final")
	}
}
