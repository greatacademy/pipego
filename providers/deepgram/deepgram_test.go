package deepgram_test

import (
	"context"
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
	"github.com/greatacademy/pipego/providers/deepgram"
)

func TestDeepgramStreamingSTT(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		if _, _, err := conn.Read(r.Context()); err != nil {
			return
		}
		msg, _ := json.Marshal(map[string]any{
			"is_final": true,
			"channel": map[string]any{
				"alternatives": []map[string]any{{"transcript": "hello deepgram"}},
			},
		})
		_ = conn.Write(r.Context(), ws.MessageText, msg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	stt := deepgram.NewSTTService(deepgram.STTConfig{APIKey: "dg-key", URL: wsURL})

	got := make(chan string, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			got <- tf.Text
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(stt, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1), pipeline.Downstream)

	select {
	case text := <-got:
		if text != "hello deepgram" {
			t.Fatalf("got = %q, want = %q", text, "hello deepgram")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Deepgram transcript")
	}
}

// source: tests/test_deepgram_tts.py
func TestDeepgramAuraTTS(t *testing.T) {
	pcm := []byte{1, 2, 3, 4, 5, 6}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/speak" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(pcm)
	}))
	defer srv.Close()

	tts := deepgram.NewTTSService(deepgram.TTSConfig{APIKey: "dg-key", BaseURL: srv.URL})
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

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello aura"), pipeline.Downstream)

	select {
	case out := <-got:
		if len(out) != len(pcm) {
			t.Fatalf("got %d bytes, want %d", len(out), len(pcm))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Deepgram TTS audio")
	}
}

// source: tests/test_websocket_stt_reconnect.py
func TestDeepgramReconnectAndKeepalive(t *testing.T) {
	var connCount atomic.Int32
	keepaliveSeen := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		n := connCount.Add(1)
		if n == 1 {
			// Drop first connection immediately to force reconnect.
			_ = conn.Close(ws.StatusInternalError, "drop")
			return
		}
		for {
			typ, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if typ == ws.MessageText && strings.Contains(string(data), "KeepAlive") {
				select {
				case keepaliveSeen <- struct{}{}:
				default:
				}
				msg, _ := json.Marshal(map[string]any{
					"is_final": true,
					"channel": map[string]any{
						"alternatives": []map[string]any{{"transcript": "after reconnect"}},
					},
				})
				_ = conn.Write(r.Context(), ws.MessageText, msg)
				return
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	stt := deepgram.NewSTTService(deepgram.STTConfig{
		APIKey:            "dg-key",
		URL:               wsURL,
		KeepaliveInterval: 20 * time.Millisecond,
		ReconnectBackoff:  10 * time.Millisecond,
	})

	got := make(chan string, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			got <- tf.Text
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(stt, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	select {
	case text := <-got:
		if text != "after reconnect" {
			t.Fatalf("got = %q, want = %q", text, "after reconnect")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for reconnect transcript (conns=%d)", connCount.Load())
	}
	select {
	case <-keepaliveSeen:
	default:
		t.Fatalf("expected KeepAlive message on reconnected socket")
	}
}

func TestDeepgramSTTKeytermsMultiLanguageAndTTSTextTransform(t *testing.T) {
	stt := deepgram.NewSTTService(deepgram.STTConfig{
		APIKey:   "dg-key",
		Model:    "nova-3",
		Language: "multi",
		Keyterms: []string{"盗梦空间", "Christopher Nolan", "  "},
	})
	u, err := url.Parse(stt.EndpointURL())
	if err != nil {
		t.Fatalf("parse EndpointURL: %v", err)
	}
	if got := u.Query().Get("language"); got != "multi" {
		t.Fatalf("language = %q, want %q", got, "multi")
	}
	kt := u.Query()["keyterm"]
	if len(kt) != 2 || kt[0] != "盗梦空间" || kt[1] != "Christopher Nolan" {
		t.Fatalf("keyterms = %#v, want [盗梦空间 Christopher Nolan]", kt)
	}

	gotText := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotText <- body.Text
		_, _ = w.Write([]byte{1, 2, 3, 4})
	}))
	defer srv.Close()

	tts := deepgram.NewTTSService(deepgram.TTSConfig{
		APIKey:        "dg-key",
		BaseURL:       srv.URL,
		TextTransform: strings.ToUpper,
	})
	p := pipeline.New(tts)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello aura"), pipeline.Downstream)
	select {
	case txt := <-gotText:
		if txt != "HELLO AURA" {
			t.Fatalf("transformed text = %q, want %q", txt, "HELLO AURA")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Deepgram TTS request")
	}
}
