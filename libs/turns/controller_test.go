package turns_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/turns"
)

type fixedVAD float64

func (v fixedVAD) VoiceConfidence(_ context.Context, _ []byte, _ int) (float64, error) {
	return float64(v), nil
}

func TestTurnControllerEmitsStartInterruptAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loud, _ := audio.GenerateDTMF('1', 16000, 100*time.Millisecond)
		silent := make([]byte, len(loud))

		vad := audio.NewVADController(fixedVAD(0.95), audio.VADParams{
			Confidence: 0.7,
			StartSecs:  0.1,
			StopSecs:   0.1,
			MinVolume:  0.01,
		})
		ctrl := turns.NewTurnController(vad, turns.WithAllowInterruptions(true))

		res, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{ctrl},
			frames.NewInputAudioRawFrame(loud, 16000, 1),
			frames.NewInputAudioRawFrame(silent, 16000, 1),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}

		var gotStart, gotStop, gotInterrupt bool
		for _, f := range res.Downstream {
			switch f.(type) {
			case *frames.UserStartedSpeakingFrame:
				gotStart = true
			case *frames.UserStoppedSpeakingFrame:
				gotStop = true
			case *frames.InterruptionFrame:
				gotInterrupt = true
			}
		}
		if !gotStart || !gotStop || !gotInterrupt {
			t.Fatalf("expected start/stop/interrupt frames, got start=%v stop=%v interrupt=%v", gotStart, gotStop, gotInterrupt)
		}
	})
}
