package eval

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestRunSimulationPersonaAndEventMatcher(t *testing.T) {
	ctx := context.Background()

	// Simulated booking bot that invokes lookup_table then confirm_booking across two turns.
	bot := pipeline.FuncProcessor("BookingBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if err := bp.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		tf, ok := f.(*frames.TranscriptionFrame)
		if !ok || dir != pipeline.Downstream {
			return nil
		}
		_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		if strings.Contains(strings.ToLower(tf.Text), "table") {
			args := map[string]any{"guests": 2}
			_ = bp.PushFrame(ctx, frames.NewFunctionCallInProgressFrame("lookup_table", "tc1", args), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewFunctionCallResultFrame("lookup_table", "tc1", args, "7pm available", true), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("We have 7pm open for 2 guests. Would you like me to confirm?"), pipeline.Downstream)
		} else {
			args := map[string]any{"time": "7pm"}
			_ = bp.PushFrame(ctx, frames.NewFunctionCallInProgressFrame("confirm_booking", "tc2", args), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewFunctionCallResultFrame("confirm_booking", "tc2", args, "CONF-99", true), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Confirmed! Your reservation code is CONF-99."), pipeline.Downstream)
		}
		return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	})

	persona := Persona{
		Name:             "Diner",
		Goal:             "Book a table for 2 at 7pm and obtain a confirmation code",
		InitialUtterance: "Hi, I need a table for 2 tonight.",
		NextUtterance: func(_ context.Context, history []ConversationTurn) (string, bool, error) {
			last := history[len(history)-1]
			if strings.Contains(last.BotText, "CONF-99") {
				return "", true, nil
			}
			return "Yes, please confirm 7pm!", false, nil
		},
	}

	rep, err := RunSimulation(ctx, SimulationConfig{
		Persona:  persona,
		MaxTurns: 5,
		Judge: func(_ context.Context, _ Persona, history []ConversationTurn) (float64, bool, string, error) {
			ok := len(history) == 2 && strings.Contains(history[1].BotText, "CONF-99")
			return 0.98, ok, "booking completed cleanly", nil
		},
	}, bot)
	if err != nil {
		t.Fatalf("RunSimulation: %v", err)
	}
	if !rep.GoalReached || !rep.Passed || len(rep.Turns) != 2 {
		t.Fatalf("unexpected simulation report: %+v", rep)
	}
	m := rep.Matcher()
	if err := m.ExpectToolCalled("lookup_table"); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectToolOrder("lookup_table", "confirm_booking"); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectFrameSequence("UserStartedSpeakingFrame", "LLMFullResponseStartFrame", "LLMFullResponseEndFrame"); err != nil {
		t.Fatal(err)
	}
	if err := m.ExpectNoErrors(); err != nil {
		t.Fatal(err)
	}
}

func TestRunAudioScenario(t *testing.T) {
	ctx := context.Background()

	// Energy-detecting mock STT + LLM processor responding when speech audio followed by silence arrives.
	inSpeech := false
	audioBot := pipeline.FuncProcessor("AudioEchoBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.InputAudioRawFrame); ok && len(af.Audio) >= 2 {
			sample := int16(binary.LittleEndian.Uint16(af.Audio[:2]))
			if sample > 1000 {
				inSpeech = true
			} else if inSpeech && sample == 0 {
				inSpeech = false
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Heard clear audio!"), pipeline.Downstream)
				return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	rep, err := RunAudioScenario(ctx, AudioScenario{
		Name: "audio-turn",
		Synthesizer: func(_ context.Context, _ string) ([]byte, int, error) {
			pcm := make([]byte, 16000/10*2) // 100ms @ 16kHz
			for i := 0; i < len(pcm); i += 2 {
				binary.LittleEndian.PutUint16(pcm[i:], uint16(5000))
			}
			return pcm, 16000, nil
		},
		Turns: []AudioTurn{
			{
				UserText:          "Hello via audio",
				TrailingSilenceMs: 100,
				Assertions:        []Assertion{{Contains: "Heard clear audio"}},
			},
		},
	}, []pipeline.Processor{audioBot})
	if err != nil {
		t.Fatalf("RunAudioScenario: %v", err)
	}
	if !rep.Passed || len(rep.Turns) != 1 {
		t.Fatalf("unexpected audio report: %+v", rep)
	}
}
