package azure_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/azure"
)

// source: tests/test_azure_tts.py
func TestAzureSpeechTTS(t *testing.T) {
	pcm := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Ocp-Apim-Subscription-Key") != "az-key" {
			http.Error(w, "missing key", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write(pcm)
	}))
	defer srv.Close()

	tts := azure.NewTTSService(azure.TTSConfig{APIKey: "az-key", Endpoint: srv.URL})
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

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("hello azure"), pipeline.Downstream)

	select {
	case out := <-got:
		if len(out) != len(pcm) {
			t.Fatalf("got %d bytes, want %d", len(out), len(pcm))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Azure TTS audio")
	}
}
