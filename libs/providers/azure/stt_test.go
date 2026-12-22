package azure

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type sttRoundTripFunc func(*http.Request) (*http.Response, error)

func (f sttRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAzureSTTService(t *testing.T) {
	ctx := context.Background()
	hc := &http.Client{
		Transport: sttRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Ocp-Apim-Subscription-Key") != "az_key" {
				t.Fatalf("missing subscription key header")
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewBufferString(`{"RecognitionStatus":"Success","DisplayText":"Hello from Azure STT."}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	stt := NewSTTService(STTConfig{APIKey: "az_key", Region: "westus2", HTTPClient: hc})
	h, err := pipeline.NewHarness(ctx, stt)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	_ = h.Push(ctx, frames.NewUserStartedSpeakingFrame())
	time.Sleep(10 * time.Millisecond)
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	time.Sleep(10 * time.Millisecond)
	_ = h.Push(ctx, frames.NewUserStoppedSpeakingFrame())
	time.Sleep(30 * time.Millisecond)

	var got string
	for _, f := range h.Downstream() {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			got = tf.Text
		}
	}
	if got != "Hello from Azure STT." {
		t.Fatalf("expected Azure transcript, got %q", got)
	}
}
