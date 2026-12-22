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

	// Denoise 10ms @ 48kHz and 20ms @ 16kHz (auto-resample round-trip).
	den, err := sess.Denoise(make([]byte, 960), 48000)
	if err != nil {
		t.Fatalf("Denoise 48k: %v", err)
	}
	if len(den) != 960 {
		t.Fatalf("Denoise 48k length: got = %d, want = 960", len(den))
	}
	den16, err := sess.Denoise(make([]byte, 640), 16000)
	if err != nil {
		t.Fatalf("Denoise 16k: %v", err)
	}
	if len(den16) == 0 || len(den16)%2 != 0 {
		t.Fatalf("Denoise 16k unexpected length: %d", len(den16))
	}

	// Silero VAD on 16kHz WASM, native 8kHz branch, and auto-resampled 24kHz.
	if err := sess.InitSileroVAD(t.Context()); err != nil {
		t.Fatalf("InitSileroVAD: %v", err)
	}
	for _, tc := range []struct {
		rate  int
		bytes int
	}{
		{8000, 512},   // 32ms @ 8kHz native Silero branch
		{16000, 1024}, // 32ms @ 16kHz WASM branch
		{24000, 1536}, // 32ms @ 24kHz auto-resampled
	} {
		prob, err := sess.VoiceConfidence(t.Context(), make([]byte, tc.bytes), tc.rate)
		if err != nil {
			t.Fatalf("VoiceConfidence(%dHz): %v", tc.rate, err)
		}
		if prob < 0 || prob > 0.2 {
			t.Fatalf("VoiceConfidence(%dHz) expected low probability for silence, got = %v", tc.rate, prob)
		}
	}
	sess.ResetSileroVAD(t.Context())
}
