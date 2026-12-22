package avatar

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAvatarProvidersSessionAndLipSyncPipeline(t *testing.T) {
	ctx := context.Background()
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/v2/conversations":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"conversation_id":"tv_1","conversation_url":"https://tavus.daily.co/tv_1"}`)),
					Header:     make(http.Header),
				}, nil
			case "/v1/streaming.new":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"data":{"session_id":"hg_1","url":"wss://heygen.example/ws","access_token":"tok"}}`)),
					Header:     make(http.Header),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"session_id":"ls_1","ws_url":"wss://lemonslice.example/ws"}`)),
					Header:     make(http.Header),
				}, nil
			}
		}),
	}

	for _, kind := range []ProviderKind{ProviderTavus, ProviderHeyGen, ProviderLemonSlice} {
		svc := NewService(Config{Provider: kind, APIKey: "k", ReplicaID: "rep1", HTTPClient: hc})
		sess, err := svc.CreateSession(ctx)
		if err != nil || sess.SessionID == "" {
			t.Fatalf("%s CreateSession: sess=%+v err=%v", kind, sess, err)
		}
		if raw, err := svc.EncodeAudioEvent([]byte{1, 2, 3, 4}, 24000); err != nil || len(raw) == 0 {
			t.Fatalf("%s EncodeAudioEvent: %v", kind, err)
		}
	}

	var interrupted atomic.Bool
	svc := NewService(Config{
		Provider: ProviderTavus,
		RenderHook: func(_ context.Context, _ []byte, _ int, intr bool) ([]*frames.OutputImageRawFrame, error) {
			if intr {
				interrupted.Store(true)
				return nil, nil
			}
			return []*frames.OutputImageRawFrame{
				frames.NewOutputImageRawFrame([]byte{0xFF, 0x00, 0xAA}, 512, 512, "rgb"),
			}, nil
		},
	})
	h, err := pipeline.NewHarness(ctx, svc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	_ = h.Push(ctx, frames.NewTTSAudioRawFrame(make([]byte, 640), 24000, 1))
	time.Sleep(15 * time.Millisecond)
	_ = h.Push(ctx, frames.NewInterruptionFrame())
	time.Sleep(30 * time.Millisecond)

	var gotVideo bool
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.OutputImageRawFrame); ok {
			gotVideo = true
		}
	}
	if !gotVideo || !interrupted.Load() {
		t.Fatalf("expected lip-sync video frame (%v) and interruption signal (%v)", gotVideo, interrupted.Load())
	}
}
