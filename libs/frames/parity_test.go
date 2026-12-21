package frames_test

import (
	"testing"

	"github.com/greatacademy/pipego/libs/frames"
)

// source: tests/test_frames_interruptible.py
func TestFramesInterruptibleDefaultsAndOverrides(t *testing.T) {
	uninterruptibleDefaults := []frames.Frame{
		frames.NewStartFrame(),
		frames.NewEndFrame(),
		frames.NewStopFrame(),
		frames.NewCancelFrame("abort"),
		frames.NewInterruptionFrame(),
		frames.NewErrorFrame("err", nil, false),
		frames.NewHeartbeatFrame(1),
		frames.NewFunctionCallInProgressFrame("fn", "id", nil),
		frames.NewFunctionCallResultFrame("fn", "id", nil, "ok", true),
	}
	for _, f := range uninterruptibleDefaults {
		if f.Interruptible() {
			t.Errorf("%s should default to Interruptible()=false", f.Name())
		}
	}

	interruptibleDefaults := []frames.Frame{
		frames.NewTextFrame("hello"),
		frames.NewLLMTextFrame("tok"),
		frames.NewTTSSpeakFrame("speak"),
		frames.NewAudioRawFrame([]byte{0, 0}, 16000, 1),
		frames.NewInputAudioRawFrame([]byte{0, 0}, 16000, 1),
		frames.NewOutputAudioRawFrame([]byte{0, 0}, 24000, 1),
		frames.NewTTSAudioRawFrame([]byte{0, 0}, 24000, 1),
		frames.NewTranscriptionFrame("hi", "u1", "en"),
		frames.NewInterimTranscriptionFrame("h", "u1", "en"),
		frames.NewLLMFullResponseStartFrame(),
		frames.NewLLMFullResponseEndFrame(),
	}
	for _, f := range interruptibleDefaults {
		if !f.Interruptible() {
			t.Errorf("%s should default to Interruptible()=true", f.Name())
		}
		// Uninterruptible speak+transfer pattern: override per instance.
		f.SetInterruptible(false)
		if f.Interruptible() {
			t.Errorf("%s SetInterruptible(false) did not stick", f.Name())
		}
	}
}

// source: tests/test_frames_input_output.py
func TestFramesInputOutputAudioAndImageTypes(t *testing.T) {
	inImg := frames.NewInputImageRawFrame([]byte{1, 2, 3}, 640, 480, "RGB")
	outImg := frames.NewOutputImageRawFrame([]byte{4, 5, 6}, 320, 240, "JPEG")
	if inImg.Width != 640 || inImg.Height != 480 || inImg.Format != "RGB" {
		t.Fatalf("unexpected input image: %+v", inImg)
	}
	if outImg.Width != 320 || outImg.Height != 240 || outImg.Format != "JPEG" {
		t.Fatalf("unexpected output image: %+v", outImg)
	}
	var _ frames.DataFrame = inImg
	var _ frames.DataFrame = outImg
}
