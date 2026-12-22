package aws

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAWSBedrockPollyAndTranscribe(t *testing.T) {
	ctx := context.Background()
	creds := Credentials{AccessKeyID: "AKIA_TEST", SecretAccessKey: "SECRET_TEST", Region: "us-west-2"}

	callNum := 0
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
				t.Fatalf("missing SigV4 header on %s", r.URL.String())
			}
			switch {
			case strings.Contains(r.URL.Path, "/converse"):
				callNum++
				if callNum == 1 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(bytes.NewBufferString(`{"output":{"message":{"role":"assistant","content":[{"toolUse":{"toolUseId":"t1","name":"get_temp","input":{"city":"LA"}}}]}},"usage":{"inputTokens":12,"outputTokens":8}}`)),
						Header:     make(http.Header),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"output":{"message":{"role":"assistant","content":[{"text":"It is 72F in LA."}]}},"usage":{"inputTokens":20,"outputTokens":9}}`)),
					Header:     make(http.Header),
				}, nil
			case r.URL.Path == "/v1/speech":
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(make([]byte, 640))),
					Header:     make(http.Header),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"transcript":"hello bedrock"}`)),
					Header:     make(http.Header),
				}, nil
			}
		}),
	}

	stt := NewTranscribeSTT(TranscribeConfig{Credentials: creds, HTTPClient: hc})
	bedrock := NewBedrockLLM(BedrockConfig{Credentials: creds, HTTPClient: hc})
	polly := NewPollyTTS(PollyConfig{Credentials: creds, HTTPClient: hc})

	lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are helpful."})
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{Name: "get_temp", Description: "Look up temperature"},
		Handler: func(_ context.Context, _ map[string]any) (any, error) {
			return "72F", nil
		},
	})
	userAgg := llm.NewUserAggregator(lctx)

	h, err := pipeline.NewHarness(ctx, stt, userAgg, bedrock, polly)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	_ = h.Push(ctx, frames.NewUserStartedSpeakingFrame())
	time.Sleep(10 * time.Millisecond)
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1))
	time.Sleep(10 * time.Millisecond)
	_ = h.Push(ctx, frames.NewUserStoppedSpeakingFrame())

	deadline := time.Now().Add(time.Second)
	var gotText, gotAudio bool
	for time.Now().Before(deadline) && (!gotText || !gotAudio) {
		for _, f := range h.Downstream() {
			switch v := f.(type) {
			case *frames.TTSTextFrame:
				if strings.Contains(v.Text, "72F") {
					gotText = true
				}
			case *frames.TTSAudioRawFrame:
				if len(v.Audio) > 0 {
					gotAudio = true
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !gotText || !gotAudio {
		t.Fatalf("expected Bedrock tool-assisted reply (%v) and Polly PCM audio (%v)", gotText, gotAudio)
	}
}
