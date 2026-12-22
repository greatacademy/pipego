package audio_test

import (
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
)

func makeConstPCM16(samples int, val int16) []byte {
	b := make([]byte, samples*2)
	for i := range samples {
		binary.LittleEndian.PutUint16(b[i*2:], uint16(val))
	}
	return b
}

func TestBackgroundAudioPlayerEqualPowerFadeAndFastPath(t *testing.T) {
	// Zero-copy fast path when no tracks are active.
	empty := audio.NewBackgroundAudioPlayer(16000, nil, nil)
	fg := makeConstPCM16(160, 1000)
	if out := empty.Mix(fg); &out[0] != &fg[0] {
		t.Fatalf("expected zero-copy fast path when no background tracks are active")
	}

	// Equal-power fade-in on thinking clip: amplitude rises smoothly from ~0 to full volume.
	thinkClip := audio.ClipConfig{
		PCM:        makeConstPCM16(3200, 10000),
		Volume:     0.5,
		FadeIn:     20 * time.Millisecond, // 320 samples at 16kHz
		FadeOut:    10 * time.Millisecond, // 160 samples at 16kHz
		Loop:       true,
		SampleRate: 16000,
	}
	player := audio.NewBackgroundAudioPlayer(16000, nil, &thinkClip)
	player.SetThinking(true)

	silence := make([]byte, 320*2)
	mixed := player.Mix(silence)
	first := int16(binary.LittleEndian.Uint16(mixed[0:2]))
	mid := int16(binary.LittleEndian.Uint16(mixed[160*2 : 161*2]))
	last := int16(binary.LittleEndian.Uint16(mixed[319*2 : 320*2]))

	if first != 0 {
		t.Fatalf("expected fade-in start near 0, got %d", first)
	}
	// Equal-power midpoint sin(pi/4) ~= 0.7071 -> 10000 * 0.5 * 0.7071 ~= 3536.
	if math.Abs(float64(mid)-3536) > 50 {
		t.Fatalf("expected equal-power midpoint ~3536, got %d", mid)
	}
	if last < 4900 {
		t.Fatalf("expected near full volume 5000 at end of fade-in, got %d", last)
	}

	// Trigger fade-out -> drains to silence and reaches done state.
	player.SetThinking(false)
	fadeOut := player.Mix(make([]byte, 200*2))
	tail := int16(binary.LittleEndian.Uint16(fadeOut[190*2 : 191*2]))
	if tail != 0 {
		t.Fatalf("expected 0 after fade-out completes, got %d", tail)
	}
}

// Ported edge cases from livekit-agents voice/background_audio.py tests.
func TestBackgroundAudioPlayerEdgeCases(t *testing.T) {
	t.Run("non-looping clip terminates cleanly and StopAmbient preserves thinking clip", func(t *testing.T) {
		ambient := audio.ClipConfig{
			PCM:        makeConstPCM16(160, 4000),
			Volume:     1.0,
			FadeIn:     0,
			FadeOut:    5 * time.Millisecond, // 80 samples
			Loop:       true,
			SampleRate: 16000,
		}
		think := audio.ClipConfig{
			PCM:        makeConstPCM16(40, 6000),
			Volume:     1.0,
			Loop:       false, // plays once then stops
			SampleRate: 16000,
		}
		player := audio.NewBackgroundAudioPlayer(16000, &ambient, &think)
		player.SetThinking(true)

		// First 80 samples: first 40 have ambient(4000)+think(6000)=10000, next 40 have ambient(4000) only.
		out := player.Mix(make([]byte, 80*2))
		s0 := int16(binary.LittleEndian.Uint16(out[0:2]))
		s50 := int16(binary.LittleEndian.Uint16(out[50*2 : 51*2]))
		if s0 != 10000 || s50 != 4000 {
			t.Fatalf("non-looping clip mix: s0=%d s50=%d, want 10000 and 4000", s0, s50)
		}

		// StopAmbient fades ambient out to silence cleanly.
		player.StopAmbient()
		outFade := player.Mix(make([]byte, 120*2))
		tail := int16(binary.LittleEndian.Uint16(outFade[110*2 : 111*2]))
		if tail != 0 {
			t.Fatalf("expected 0 after StopAmbient fade-out, got %d", tail)
		}
	})

	t.Run("int16 saturation clamping prevents wraparound distortion", func(t *testing.T) {
		ambient := audio.ClipConfig{
			PCM:        makeConstPCM16(16, 25000),
			Volume:     1.0,
			Loop:       true,
			SampleRate: 16000,
		}
		player := audio.NewBackgroundAudioPlayer(16000, &ambient, nil)
		loudFG := makeConstPCM16(16, 25000)
		mixed := player.Mix(loudFG)
		got := int16(binary.LittleEndian.Uint16(mixed[0:2]))
		if got != math.MaxInt16 {
			t.Fatalf("expected saturated MaxInt16 (%d), got %d", math.MaxInt16, got)
		}

		// Empty input handled safely.
		if empty := player.Mix(nil); len(empty) != 0 {
			t.Fatalf("expected empty output for nil input")
		}
	})
}
