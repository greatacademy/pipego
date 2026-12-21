package audio_test

import (
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
)

// source: tests/test_dtmf_utils.py
func TestAll16DTMFDigitsAndInvalidDigit(t *testing.T) {
	digits := []rune{'0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '*', '#', 'A', 'B', 'C', 'D'}
	for _, d := range digits {
		pcm, err := audio.GenerateDTMF(d, 8000, 40*time.Millisecond)
		if err != nil {
			t.Fatalf("GenerateDTMF(%q): %v", d, err)
		}
		// 40ms @ 8kHz = 320 samples = 640 bytes.
		if len(pcm) != 640 {
			t.Fatalf("digit %q length: got = %d, want = 640", d, len(pcm))
		}
		if audio.RMSVolume(pcm) < 0.1 {
			t.Fatalf("digit %q tone too quiet", d)
		}
	}
	if _, err := audio.GenerateDTMF('Z', 8000, 20*time.Millisecond); err == nil {
		t.Fatalf("expected error for invalid DTMF digit 'Z'")
	}
}

// source: tests/test_audio_utils.py
func TestMixPCM16SaturationClamping(t *testing.T) {
	// Max positive int16 (32767) + max positive int16 should saturate cleanly without wrap-around.
	maxPos := []byte{0xFF, 0x7F}
	mixed := audio.MixPCM16(maxPos, maxPos)
	if mixed[0] != 0xFF || mixed[1] != 0x7F {
		t.Fatalf("expected saturation at 32767, got %x", mixed)
	}
}

// source: tests/test_vad_controller.py
func TestVADControllerRejectsBriefNoiseAndRespectsReset(t *testing.T) {
	loud, _ := audio.GenerateDTMF('1', 16000, 50*time.Millisecond)
	silent := make([]byte, len(loud))

	ctrl := audio.NewVADController(staticVAD(0.95), audio.VADParams{
		Confidence: 0.7,
		StartSecs:  0.15,
		StopSecs:   0.15,
		MinVolume:  0.01,
	})

	// 50ms burst (< 150ms StartSecs) followed by silence must return to Quiet without Speaking.
	st, _ := ctrl.Analyze(t.Context(), loud, 16000)
	if st != audio.VADStateStarting {
		t.Fatalf("expected Starting, got %v", st)
	}
	st, _ = ctrl.Analyze(t.Context(), silent, 16000)
	if st != audio.VADStateQuiet {
		t.Fatalf("brief noise should revert to Quiet, got %v", st)
	}

	// Reach Speaking, then Reset should immediately restore Quiet.
	for range 3 {
		st, _ = ctrl.Analyze(t.Context(), loud, 16000)
	}
	if st != audio.VADStateSpeaking {
		t.Fatalf("expected Speaking, got %v", st)
	}
	ctrl.Reset()
	if ctrl.State() != audio.VADStateQuiet {
		t.Fatalf("expected Quiet after Reset, got %v", ctrl.State())
	}
}
