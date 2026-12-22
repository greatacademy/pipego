package classifiers_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/http"
	"testing"

	"github.com/greatacademy/pipego/libs/classifiers"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestLLMAndToneVoiceClassifiers(t *testing.T) {
	tc := classifiers.NewToneClassifier()
	d1, err := tc.Classify(t.Context(), classifiers.Input{Text: "Wait, I think I want um..."})
	if err != nil || d1.Tone != "hesitant" || d1.EndOfTurn {
		t.Fatalf("expected hesitant non-EOT decision, got %+v (err=%v)", d1, err)
	}

	vc := classifiers.NewVoiceClassifier()
	loud := make([]byte, 640)
	for i := range 320 {
		v := int16(0.5 * 32767.0 * math.Sin(2*math.Pi*600*float64(i)/16000.0))
		binary.LittleEndian.PutUint16(loud[i*2:], uint16(v))
	}
	vd, err := vc.Classify(t.Context(), classifiers.Input{AudioPCM16: loud, SampleRate: 16000})
	if err != nil || vd.VoiceCue != "energetic" {
		t.Fatalf("expected energetic voice cue, got %+v (err=%v)", vd, err)
	}

	lc := classifiers.NewLLMClassifier("turn-llm", "", []string{"complete", "incomplete"}, func(_ context.Context, _, _ string) (string, error) {
		return "complete", nil
	})
	ld, err := lc.Classify(t.Context(), classifiers.Input{Text: "Book the flight for tomorrow."})
	if err != nil || !ld.EndOfTurn || ld.Label != "complete" {
		t.Fatalf("unexpected LLMClassifier decision: %+v (err=%v)", ld, err)
	}
}

func TestExternalDecisionClassifiersAndPipelineProcessor(t *testing.T) {
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader([]byte(`{"label":"respond_now","confidence":0.94,"end_of_turn":true,"should_respond":true,"tone":"excited"}`))),
			}, nil
		}),
	}

	clef := classifiers.NewCloudflareClefClassifier("http://clef.local/v1", "k", hc)
	var seen classifiers.Decision
	proc := classifiers.NewProcessor(clef, func(_ context.Context, d classifiers.Decision) {
		seen = d
	})

	res, err := pipeline.RunTest(
		t.Context(),
		[]pipeline.Processor{proc},
		frames.NewInputAudioRawFrame(make([]byte, 640), 16000, 1),
		frames.NewTranscriptionFrame("That sounds awesome!", "u1", "en"),
	)
	if err != nil {
		t.Fatalf("RunTest ClassifierProcessor: %v", err)
	}
	if !seen.EndOfTurn || seen.Provider != "cloudflare-clef" {
		t.Fatalf("unexpected seen decision: %+v", seen)
	}
	var gotPerception bool
	for _, f := range res.Downstream {
		if pf, ok := f.(*frames.PerceptionFrame); ok && pf.Tone == "excited" {
			gotPerception = true
		}
	}
	if !gotPerception {
		t.Fatal("expected PerceptionFrame downstream")
	}
}
