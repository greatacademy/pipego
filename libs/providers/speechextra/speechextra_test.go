package speechextra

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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestExtendedSTTAndTTSVendors(t *testing.T) {
	ctx := context.Background()
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/v2/pre-recorded":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"result":{"transcription":{"full_transcript":"gladia transcript"}}}`)),
					Header:     make(http.Header),
				}, nil
			case "/v1/transcribe":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"text":"soniox transcript"}`)),
					Header:     make(http.Header),
				}, nil
			case "/v2/jobs":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"transcript":"speechmatics transcript"}`)),
					Header:     make(http.Header),
				}, nil
			case "/v1/t2a_v2":
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"data":{"audio":"00010203"}}`)),
					Header:     hdr,
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(make([]byte, 480))),
					Header:     make(http.Header),
				}, nil
			}
		}),
	}

	for _, stt := range []*STTService{
		NewGladiaSTT("k", "en", hc),
		NewSonioxSTT("k", "", "en", hc),
		NewSpeechmaticsSTT("k", "en", hc),
	} {
		h, err := pipeline.NewHarness(ctx, stt)
		if err != nil {
			t.Fatalf("NewHarness(%s): %v", stt.Name(), err)
		}
		_ = h.Push(ctx, frames.NewUserStartedSpeakingFrame())
		time.Sleep(10 * time.Millisecond)
		_ = h.Push(ctx, frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
		time.Sleep(10 * time.Millisecond)
		_ = h.Push(ctx, frames.NewUserStoppedSpeakingFrame())
		time.Sleep(25 * time.Millisecond)
		var got bool
		for _, f := range h.Downstream() {
			if tf, ok := f.(*frames.TranscriptionFrame); ok && tf.Text != "" {
				got = true
			}
		}
		_ = h.Close()
		if !got {
			t.Fatalf("%s did not emit TranscriptionFrame", stt.Name())
		}
	}

	for _, tts := range []pipeline.Processor{
		NewFishTTS("k", "ref1", hc),
		NewMiniMaxTTS("k", "male-1", "", hc),
		NewRimeTTS("k", "celeste", "", hc),
	} {
		h, err := pipeline.NewHarness(ctx, tts)
		if err != nil {
			t.Fatalf("NewHarness(%s): %v", tts.Name(), err)
		}
		_ = h.Push(ctx, frames.NewTTSSpeakFrame("Hello world."))
		time.Sleep(30 * time.Millisecond)
		var got bool
		for _, f := range h.Downstream() {
			if af, ok := f.(*frames.TTSAudioRawFrame); ok && len(af.Audio) > 0 {
				got = true
			}
		}
		_ = h.Close()
		if !got {
			t.Fatalf("%s did not emit TTSAudioRawFrame", tts.Name())
		}
	}
}
