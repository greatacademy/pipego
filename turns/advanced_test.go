package turns

import (
	"context"
	"encoding/binary"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

func makePCMChunk(amp int16, durationMs, sampleRate int) []byte {
	samples := sampleRate * durationMs / 1000
	buf := make([]byte, samples*2)
	for i := 0; i < len(buf); i += 2 {
		binary.LittleEndian.PutUint16(buf[i:], uint16(amp))
	}
	return buf
}

func TestEagerStopWithSpeculationGateAndVADParamsUpdate(t *testing.T) {
	ctx := context.Background()
	vad := audio.NewVADController(audio.EnergyVAD{Threshold: 0.02}, audio.VADParams{
		Confidence: 0.5,
		StartSecs:  0.04,
		StopSecs:   0.20,
		MinVolume:  0.01,
	})
	gate := NewSpeculationGate()
	eager := NewEagerUserTurnStopStrategy(nil, 0.5)
	tc := NewTurnController(vad, WithStopStrategies(eager), WithSpeculationGate(gate))

	// Simulated speculative LLM processor triggered on EagerUserTurnStoppedFrame.
	specLLM := pipeline.FuncProcessor("SpecLLM", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if err := bp.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		if _, ok := f.(*EagerUserTurnStoppedFrame); ok {
			_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("speculative-reply"), pipeline.Downstream)
			return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}
		return nil
	})

	h, err := pipeline.NewHarness(ctx, tc, specLLM, gate)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	// Dynamically update StopSecs via VADParamsUpdateFrame to 0.12s.
	_ = h.Push(ctx, frames.NewVADParamsUpdateFrame(0.12))
	time.Sleep(15 * time.Millisecond)
	if got := vad.Params().StopSecs; got != 0.12 {
		t.Fatalf("expected StopSecs=0.12, got %v", got)
	}

	// 60ms speech -> starts turn
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(8000, 60, 16000), 16000, 1))
	// 40ms silence -> VADStateStopping -> EagerUserTurnStoppedFrame -> SpecLLM buffers in SpeculationGate
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(0, 40, 16000), 16000, 1))
	time.Sleep(25 * time.Millisecond)

	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.LLMTextFrame); ok {
			t.Fatal("speculative LLMTextFrame leaked through SpeculationGate before turn completion")
		}
	}

	// Another 100ms silence -> VADStateQuiet -> confirms stop and releases SpeculationGate!
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(0, 100, 16000), 16000, 1))
	time.Sleep(30 * time.Millisecond)

	var released bool
	var stopped bool
	for _, f := range h.Downstream() {
		if lt, ok := f.(*frames.LLMTextFrame); ok && lt.Text == "speculative-reply" {
			released = true
		}
		if _, ok := f.(*frames.UserStoppedSpeakingFrame); ok {
			stopped = true
		}
	}
	if !released || !stopped {
		t.Fatalf("expected speculative reply released (%v) and UserStoppedSpeaking (%v)", released, stopped)
	}
}

func TestExternalWakeClassifierLLMAndEmptyTurnStrategies(t *testing.T) {
	ctx := context.Background()

	// 1. FirstSpeechMuteStrategy & AlwaysMuteStrategy
	fsMute := NewFirstSpeechMuteStrategy()
	if fsMute.ShouldMute(frames.NewInputAudioRawFrame(nil, 16000, 1)) {
		t.Fatal("should not mute before bot starts first speech")
	}
	fsMute.ShouldMute(frames.NewBotStartedSpeakingFrame())
	if !fsMute.ShouldMute(frames.NewInputAudioRawFrame(nil, 16000, 1)) {
		t.Fatal("should mute during bot's first speech")
	}
	fsMute.ShouldMute(frames.NewBotStoppedSpeakingFrame())
	fsMute.ShouldMute(frames.NewBotStartedSpeakingFrame())
	if fsMute.ShouldMute(frames.NewInputAudioRawFrame(nil, 16000, 1)) {
		t.Fatal("should not mute on second bot speech")
	}

	always := NewAlwaysMuteStrategy(true)
	if !always.ShouldMute(frames.NewTextFrame("x")) {
		t.Fatal("expected AlwaysMuteStrategy enabled to mute")
	}
	always.SetEnabled(false)
	if always.ShouldMute(frames.NewTextFrame("x")) {
		t.Fatal("expected AlwaysMuteStrategy disabled not to mute")
	}

	// 2. WakePhraseStart + LLMTurnCompletionStop + EmptyUserTurnProcessor
	wake := NewWakePhraseStartStrategy([]string{"hey pipego"}, 5*time.Second, true)
	llmStop := NewLLMTurnCompletionStopStrategy(80*time.Millisecond, func(_ context.Context, transcript string) (bool, error) {
		return strings.HasSuffix(transcript, "."), nil
	})
	var emptyCount atomic.Int32
	emptyFilter := NewEmptyUserTurnProcessor(func(context.Context) { emptyCount.Add(1) })

	vad := audio.NewVADController(audio.EnergyVAD{Threshold: 0.02}, audio.VADParams{
		Confidence: 0.5,
		StartSecs:  0.02,
		StopSecs:   0.04,
		MinVolume:  0.01,
	})
	tc := NewTurnController(vad, WithStartStrategies(wake), WithStopStrategies(llmStop))
	h, err := pipeline.NewHarness(ctx, tc, emptyFilter)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	// Unrelated phrase without wake phrase -> does not start turn
	_ = h.Push(ctx, frames.NewTranscriptionFrame("random background talk", "u1", "en"))
	// Wake phrase + incomplete sentence -> starts turn, silence sees incomplete sentence, waits
	_ = h.Push(ctx, frames.NewTranscriptionFrame("hey pipego I would like", "u1", "en"))
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(0, 60, 16000), 16000, 1))
	time.Sleep(25 * time.Millisecond)
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.UserStoppedSpeakingFrame); ok {
			t.Fatal("LLMTurnCompletionStopStrategy stopped prematurely on incomplete utterance")
		}
	}
	// Complete sentence -> silence immediately completes turn
	_ = h.Push(ctx, frames.NewTranscriptionFrame("a cappuccino.", "u1", "en"))
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(0, 60, 16000), 16000, 1))
	time.Sleep(30 * time.Millisecond)

	var stops int
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.UserStoppedSpeakingFrame); ok {
			stops++
		}
	}
	if stops != 1 {
		t.Fatalf("expected 1 completed turn, got %d", stops)
	}

	// Verify EmptyUserTurnProcessor drops empty turn
	hEmpty, err := pipeline.NewHarness(ctx, emptyFilter)
	if err != nil {
		t.Fatalf("hEmpty: %v", err)
	}
	defer func() { _ = hEmpty.Close() }()
	_ = hEmpty.Push(ctx, frames.NewUserStartedSpeakingFrame())
	_ = hEmpty.Push(ctx, frames.NewUserStoppedSpeakingFrame())
	time.Sleep(20 * time.Millisecond)
	if emptyCount.Load() != 1 {
		t.Fatalf("expected empty turn callback once, got %d", emptyCount.Load())
	}
}

func TestQuietVADWithCJKBargeInAndPushToTalk(t *testing.T) {
	ctx := context.Background()

	// 1. QuietVADStart + CJK MinWords=2 barge-in:
	//    - When bot is silent, VAD starts a turn immediately.
	//    - When bot is speaking (notified upstream), VAD audio alone does NOT interrupt;
	//      only a >=2-word (or >=2-CJK-char) transcription interrupts and starts a turn.
	vad := audio.NewVADController(audio.EnergyVAD{Threshold: 0.02}, audio.VADParams{
		Confidence: 0.5,
		StartSecs:  0.02,
		StopSecs:   0.04,
		MinVolume:  0.01,
	})
	bargeIn := NewTranscriptionStartStrategy(2, true)
	tc := NewTurnController(vad, WithStartStrategies(NewQuietVADTurnStartStrategy(), bargeIn))
	h, err := pipeline.NewHarness(ctx, tc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	// Bot starts speaking (upstream notification, as OutputTransport emits).
	_ = tc.QueueFrame(ctx, frames.NewBotStartedSpeakingFrame(), pipeline.Upstream)
	time.Sleep(15 * time.Millisecond)

	// Loud cough / echo audio while bot is speaking -> must NOT start turn.
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(9000, 60, 16000), 16000, 1))
	time.Sleep(20 * time.Millisecond)
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
			t.Fatal("QuietVAD started a turn while bot was speaking")
		}
	}

	// Single CJK filler char -> still below MinWords=2.
	_ = h.Push(ctx, frames.NewInterimTranscriptionFrame("嗯", "u1", "zh"))
	time.Sleep(15 * time.Millisecond)
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
			t.Fatal("single CJK char triggered MinWords=2 barge-in")
		}
	}

	// Two+ CJK chars without spaces -> triggers barge-in interruption + UserStartedSpeakingFrame!
	_ = h.Push(ctx, frames.NewInterimTranscriptionFrame("暂停一下", "u1", "zh"))
	time.Sleep(25 * time.Millisecond)
	var gotInterrupt, gotUserStart bool
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.InterruptionFrame); ok {
			gotInterrupt = true
		}
		if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
			gotUserStart = true
		}
	}
	if !gotInterrupt || !gotUserStart {
		t.Fatalf("expected CJK barge-in interrupt=%v userStart=%v", gotInterrupt, gotUserStart)
	}

	// Complete the barge-in turn, then ensure VAD works again once bot is silent.
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(0, 80, 16000), 16000, 1))
	time.Sleep(25 * time.Millisecond)
	_ = h.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(9000, 60, 16000), 16000, 1))
	time.Sleep(25 * time.Millisecond)
	starts := 0
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
			starts++
		}
	}
	if starts < 2 {
		t.Fatalf("expected second turn to start via VAD when bot is silent, got %d starts", starts)
	}

	// 2. Push-to-Talk with paired ExternalUserTurnStartStrategy + ExternalUserTurnStopStrategy.
	pttStart := NewExternalUserTurnStartStrategy(true)
	pttStop := NewExternalUserTurnStopStrategy()
	pttTC := NewTurnController(nil, WithStartStrategies(pttStart), WithStopStrategies(pttStop))
	hPTT, err := pipeline.NewHarness(ctx, pttTC)
	if err != nil {
		t.Fatalf("NewHarness PTT: %v", err)
	}
	defer func() { _ = hPTT.Close() }()

	// Audio alone never starts/stops in PTT mode.
	_ = hPTT.Push(ctx, frames.NewInputAudioRawFrame(makePCMChunk(9000, 60, 16000), 16000, 1))
	time.Sleep(15 * time.Millisecond)
	for _, f := range hPTT.Downstream() {
		if _, ok := f.(*frames.UserStartedSpeakingFrame); ok {
			t.Fatal("audio started turn in PTT mode")
		}
	}

	_ = hPTT.Push(ctx, NewExternalTurnStartFrame(true))
	_ = hPTT.Push(ctx, NewExternalTurnStopFrame())
	time.Sleep(25 * time.Millisecond)

	var pttStarts, pttStops int
	for _, f := range hPTT.Downstream() {
		switch f.(type) {
		case *frames.UserStartedSpeakingFrame:
			pttStarts++
		case *frames.UserStoppedSpeakingFrame:
			pttStops++
		}
	}
	if pttStarts != 1 || pttStops != 1 {
		t.Fatalf("expected PTT 1 start & 1 stop, got starts=%d stops=%d", pttStarts, pttStops)
	}
}
