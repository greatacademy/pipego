package deepgram_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/deepgram"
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
