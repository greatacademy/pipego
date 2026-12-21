package frames_test

import (
	"testing"

	"github.com/greatacademy/pipego/libs/frames"
)

func TestFrameMetadataAndMarkers(t *testing.T) {
	start := frames.NewStartFrame()
	interruption := frames.NewInterruptionFrame()
	end := frames.NewEndFrame()
	cancel := frames.NewCancelFrame()

	if start.ID() == 0 || interruption.ID() <= start.ID() {
		t.Fatalf("frame IDs should strictly increase: start=%d, interruption=%d", start.ID(), interruption.ID())
	}

	if start.Interruptible() || interruption.Interruptible() || end.Interruptible() || cancel.Interruptible() {
		t.Fatalf("lifecycle system/end frames must be non-interruptible by default")
	}

	var _ frames.SystemFrame = start
	var _ frames.SystemFrame = interruption
	var _ frames.SystemFrame = cancel
	var _ frames.ControlFrame = end
}
