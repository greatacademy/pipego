package assemblyai_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/assemblyai"
)

// source: tests/test_assemblyai_stt.py
func TestAssemblyAIStreamingSTT(t *testing.T) {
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
			"type":        "Turn",
			"transcript":  "hello assemblyai",
			"end_of_turn": true,
		})
		_ = conn.Write(r.Context(), ws.MessageText, msg)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	stt := assemblyai.NewSTTService(assemblyai.STTConfig{APIKey: "aai-key", URL: wsURL})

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
		if text != "hello assemblyai" {
			t.Fatalf("got = %q, want = %q", text, "hello assemblyai")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for AssemblyAI transcript")
	}
}

func TestAssemblyAIURLParamsModelLanguageAndKeyterms(t *testing.T) {
	stt := assemblyai.NewSTTService(assemblyai.STTConfig{
		APIKey:         "aai-key",
		Model:          "universal-3-6-pro",
		Language:       "zh",
		KeytermsPrompt: []string{"流浪地球", "Interstellar"},
		SampleRate:     16000,
	})
	u, err := url.Parse(stt.EndpointURL())
	if err != nil {
		t.Fatalf("parse EndpointURL: %v", err)
	}
	q := u.Query()
	if got := q.Get("speech_model"); got != "universal-3-6-pro" {
		t.Fatalf("speech_model = %q, want universal-3-6-pro", got)
	}
	if got := q.Get("language_code"); got != "zh" {
		t.Fatalf("language_code = %q, want zh", got)
	}
	var terms []string
	if err := json.Unmarshal([]byte(q.Get("keyterms_prompt")), &terms); err != nil {
		t.Fatalf("unmarshal keyterms_prompt %q: %v", q.Get("keyterms_prompt"), err)
	}
	if len(terms) != 2 || terms[0] != "流浪地球" || terms[1] != "Interstellar" {
		t.Fatalf("keyterms_prompt = %#v", terms)
	}
}
