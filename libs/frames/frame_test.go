package frames_test

import (
	"errors"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

func TestFrameMetadataAndMarkers(t *testing.T) {
	start := frames.NewStartFrame()
	interruption := frames.NewInterruptionFrame()
	end := frames.NewEndFrame()
	cancel := frames.NewCancelFrame("shutdown")
	errFrame := frames.NewErrorFrame("boom", errors.New("root"), false)
	text := frames.NewTextFrame("hello")

	if start.ID() == 0 || interruption.ID() <= start.ID() {
		t.Fatalf("frame IDs should strictly increase: start=%d, interruption=%d", start.ID(), interruption.ID())
	}

	if start.Interruptible() || interruption.Interruptible() || end.Interruptible() || cancel.Interruptible() || errFrame.Interruptible() {
		t.Fatalf("lifecycle/system frames must be non-interruptible by default")
	}

	if !text.Interruptible() {
		t.Fatalf("data frames must be interruptible by default")
	}

	text.SetInterruptible(false)
	if text.Interruptible() {
		t.Fatalf("SetInterruptible(false) did not update interruptibility")
	}

	var _ frames.SystemFrame = start
	var _ frames.SystemFrame = interruption
	var _ frames.SystemFrame = cancel
	var _ frames.SystemFrame = errFrame
	var _ frames.ControlFrame = end
	var _ frames.DataFrame = text
}

func TestAudioRawFrameDurationAndPool(t *testing.T) {
	// 20ms of 16kHz mono 16-bit PCM = 320 samples = 640 bytes.
	raw := make([]byte, 640)
	pool := frames.NewAudioPool(640)
	f := pool.NewPooledInputAudioFrame(raw, 16000, 1)

	if got, want := f.NumFrames(), 320; got != want {
		t.Fatalf("NumFrames: got = %d, want = %d", got, want)
	}
	if got, want := f.Duration(), 20*time.Millisecond; got != want {
		t.Fatalf("Duration: got = %v, want = %v", got, want)
	}

	f.Release()
	if f.Audio != nil {
		t.Fatalf("Release should nil out Audio slice")
	}
	// Double release must be safe.
	f.Release()
}

func BenchmarkAudioPool(b *testing.B) {
	pool := frames.NewAudioPool(640)
	src := make([]byte, 640)
	for b.Loop() {
		f := pool.NewPooledInputAudioFrame(src, 16000, 1)
		f.Release()
	}
}
