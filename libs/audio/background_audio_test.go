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
