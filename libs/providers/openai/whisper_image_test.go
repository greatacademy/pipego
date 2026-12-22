package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type whisperRoundTripFunc func(*http.Request) (*http.Response, error)

func (f whisperRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOpenAIWhisperSTTAndImageGen(t *testing.T) {
	ctx := context.Background()
	imgB64 := base64.StdEncoding.EncodeToString([]byte{0x89, 'P', 'N', 'G'})
	hc := &http.Client{
		Transport: whisperRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/audio/transcriptions") {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"text":"transcribed by whisper"}`)),
					Header:     make(http.Header),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewBufferString(`{"data":[{"url":"https://img.example/1.png","b64_json":"` + imgB64 + `"}]}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	whisper := NewWhisperSTTService(WhisperSTTConfig{APIKey: "sk-test", HTTPClient: hc})
	h1, err := pipeline.NewHarness(ctx, whisper)
	if err != nil {
		t.Fatalf("h1: %v", err)
	}
	defer func() { _ = h1.Close() }()

	_ = h1.Push(ctx, frames.NewUserStartedSpeakingFrame())
	time.Sleep(10 * time.Millisecond)
	_ = h1.Push(ctx, frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	time.Sleep(10 * time.Millisecond)
	_ = h1.Push(ctx, frames.NewUserStoppedSpeakingFrame())
	time.Sleep(25 * time.Millisecond)

	var gotText string
	for _, f := range h1.Downstream() {
		if tf, ok := f.(*frames.TranscriptionFrame); ok {
			gotText = tf.Text
		}
	}
	if gotText != "transcribed by whisper" {
		t.Fatalf("expected whisper transcript, got %q", gotText)
	}

	imgGen := NewImageGenService(ImageGenConfig{APIKey: "sk-test", HTTPClient: hc})
	h2, err := pipeline.NewHarness(ctx, imgGen)
	if err != nil {
		t.Fatalf("h2: %v", err)
	}
	defer func() { _ = h2.Close() }()

	_ = h2.Push(ctx, frames.NewTextFrame("a futuristic robot"))
	time.Sleep(25 * time.Millisecond)

	var gotImg *frames.URLImageRawFrame
	for _, f := range h2.Downstream() {
		if u, ok := f.(*frames.URLImageRawFrame); ok {
			gotImg = u
		}
	}
	if gotImg == nil || gotImg.URL != "https://img.example/1.png" || len(gotImg.Image) != 4 {
		t.Fatalf("unexpected generated image frame: %+v", gotImg)
	}
}
