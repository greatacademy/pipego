// Example turn-management demonstrates PipeGo's full turn-taking stack:
// Silero VAD, SmartTurn v3.2 semantic end-of-turn analysis, FalseInterruptionGuard
// (pause/resume + backchannel boundary), DynamicEndpointing (EMA), UserTurnLimit,
// and bounded SpeculationGate (mirroring Pipecat examples/turn-management).
package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	dsp "github.com/greatacademy/pipego/libs/dsp/go"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	smartturn "github.com/greatacademy/pipego/libs/smartturn/go"
	"github.com/greatacademy/pipego/libs/turns"
)

type turnDemoStats struct {
	FalseResumes      int32
	ConfirmedBargeIns int32
	RecommendedDelay  time.Duration
	SmartTurnComplete bool
	TurnLimitHit      bool
}

type playbackController struct {
	speaking atomic.Bool
	paused   atomic.Bool
}

func (p *playbackController) PausePlayback()      { p.paused.Store(true) }
func (p *playbackController) ResumePlayback()     { p.paused.Store(false) }
func (p *playbackController) IsBotSpeaking() bool { return p.speaking.Load() }

func runTurnManagementDemo(ctx context.Context) (turnDemoStats, error) {
	// 1. Initialize Rust-compiled WASM Silero VAD and SmartTurn v3.2 analyzer.
	dspRT, err := dsp.NewRuntime(ctx)
	if err != nil {
		return turnDemoStats{}, err
	}
	defer func() { _ = dspRT.Close(context.Background()) }()
	vadSess, err := dspRT.NewSession(ctx)
	if err != nil {
		return turnDemoStats{}, err
	}
	defer func() { _ = vadSess.Close(context.Background()) }()
	if err := vadSess.InitSileroVAD(ctx); err != nil {
		return turnDemoStats{}, err
	}

	stRT, err := smartturn.NewNativeRuntime()
	if err != nil {
		return turnDemoStats{}, err
	}
	defer func() { _ = stRT.Close() }()
	analyzer, err := stRT.NewAnalyzer(0.5, nil)
	if err != nil {
		return turnDemoStats{}, err
	}
	defer func() { _ = analyzer.Close() }()

	analyzer.AppendAudio(make([]byte, 16000*2), 16000) // 1s of 16kHz PCM16 audio
	pred, err := analyzer.PredictEndOfTurn(ctx)
	if err != nil {
		return turnDemoStats{}, err
	}

	// 2. Dynamic EMA endpointing modulated by SmartTurn probability.
	ep := turns.NewDynamicEndpointing(300*time.Millisecond, 2500*time.Millisecond, 0.9)
	delay := ep.ObserveProbability(pred.Probability)

	// 3. FalseInterruptionGuard with backchannel boundary + bounded SpeculationGate.
	pauser := &playbackController{}
	pauser.speaking.Store(true)

	var falseResumes, confirms atomic.Int32
	opts := turns.DefaultInterruptionOptions()
	opts.FalseInterruptionTimeout = 40 * time.Millisecond
	opts.BackchannelBoundaryStart = 500 * time.Millisecond

	guard := turns.NewFalseInterruptionGuard(
		opts,
		pauser,
		func() { falseResumes.Add(1) },
		func() { confirms.Add(1) },
	)
	specGate := turns.NewSpeculationGate(
		turns.WithMaxRetries(3),
		turns.WithMaxSpeechDuration(10*time.Second),
	)

	p := pipeline.New(guard, specGate)
	if err := p.Start(ctx); err != nil {
		return turnDemoStats{}, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)

	// Brief backchannel "uh-huh" inside boundary -> pauses, then resumes cleanly.
	_ = p.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewInterimTranscriptionFrame("uh-huh", "u1", "en"), pipeline.Downstream)
	time.Sleep(80 * time.Millisecond)

	// Substantive interruption -> confirmed immediately.
	_ = p.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame("Wait, change that to Tuesday.", "u1", "en"), pipeline.Downstream)
	time.Sleep(30 * time.Millisecond)

	// 4. UserTurnLimitStrategy across consecutive user turns.
	limit := turns.NewUserTurnLimitStrategy(6, 30*time.Second)
	now := time.Now()
	limit.Observe(frames.NewTranscriptionFrame("one two three", "u1", "en"), now)
	hit := limit.Observe(frames.NewTranscriptionFrame("four five six", "u1", "en"), now.Add(time.Second))

	return turnDemoStats{
		FalseResumes:      falseResumes.Load(),
		ConfirmedBargeIns: confirms.Load(),
		RecommendedDelay:  delay,
		SmartTurnComplete: pred.Complete,
		TurnLimitHit:      hit,
	}, nil
}

func main() {
	stats, err := runTurnManagementDemo(context.Background())
	if err != nil {
		slog.Error("turn-management demo failed", "error", err)
		return
	}
	slog.Info("turn-management completed",
		"false_resumes", stats.FalseResumes,
		"confirmed_barge_ins", stats.ConfirmedBargeIns,
		"endpointing_delay", stats.RecommendedDelay,
		"smartturn_complete", stats.SmartTurnComplete,
		"turn_limit_hit", stats.TurnLimitHit,
	)
}
