package dsp_test

import (
	"testing"

	dsp "github.com/greatacademy/pipego/libs/dsp/go"
)

func TestWASMResampleDenoiseAndSileroVAD(t *testing.T) {
	rt, err := dsp.NewRuntime(t.Context())
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() { _ = rt.Close(t.Context()) }()

	sess, err := rt.NewSession(t.Context())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer func() { _ = sess.Close(t.Context()) }()

	// Resample 20ms @ 16kHz -> 8kHz.
	out, err := sess.Resample(make([]byte, 640), 16000, 8000)
	if err != nil {
		t.Fatalf("Resample: %v", err)
	}
	if len(out) == 0 || len(out)%2 != 0 {
		t.Fatalf("unexpected resampled length: %d", len(out))
	}

	// Denoise 10ms @ 48kHz.
	den, err := sess.Denoise(make([]byte, 960), 48000)
	if err != nil {
		t.Fatalf("Denoise: %v", err)
	}
	if len(den) != 960 {
		t.Fatalf("Denoise length: got = %d, want = 960", len(den))
	}

	// Silero VAD on 32ms @ 16kHz silence.
	if err := sess.InitSileroVAD(t.Context()); err != nil {
		t.Fatalf("InitSileroVAD: %v", err)
	}
	prob, err := sess.VoiceConfidence(t.Context(), make([]byte, 1024), 16000)
	if err != nil {
		t.Fatalf("VoiceConfidence: %v", err)
	}
	if prob < 0 || prob > 0.2 {
		t.Fatalf("expected low probability for silence, got = %v", prob)
	}
}
