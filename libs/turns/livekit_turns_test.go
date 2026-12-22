package turns_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/turns"
)

type fakePauser struct {
	speaking atomic.Bool
	paused   atomic.Bool
	resumed  atomic.Int32
}

func (f *fakePauser) PausePlayback()      { f.paused.Store(true) }
func (f *fakePauser) ResumePlayback()     { f.paused.Store(false); f.resumed.Add(1) }
func (f *fakePauser) IsBotSpeaking() bool { return f.speaking.Load() }

func TestFalseInterruptionPauseResumeAndConfirm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pauser := &fakePauser{}
		pauser.speaking.Store(true)

		var falseResumes, confirms atomic.Int32
		opts := turns.DefaultInterruptionOptions()
		opts.FalseInterruptionTimeout = 100 * time.Millisecond
		opts.BackchannelBoundaryStart = 500 * time.Millisecond

		guard := turns.NewFalseInterruptionGuard(
			opts,
			pauser,
			func() { falseResumes.Add(1) },
			func() { confirms.Add(1) },
		)

		p := pipeline.New(guard)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		// Bot starts speaking -> enters backchannel boundary.
		_ = p.QueueFrame(t.Context(), frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()

		// 1. Tentative speech -> pauses playback; 1-word backchannel inside boundary does NOT confirm.
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		if !pauser.paused.Load() {
			t.Fatalf("expected playback to be paused on tentative speech")
		}
		_ = p.QueueFrame(t.Context(), frames.NewInterimTranscriptionFrame("yeah", "u1", "en"), pipeline.Downstream)
		synctest.Wait()
		if confirms.Load() != 0 {
			t.Fatalf("backchannel inside boundary should not confirm interruption")
		}

		// After FalseInterruptionTimeout without substantive speech -> playback resumes.
		time.Sleep(120 * time.Millisecond)
		synctest.Wait()
		if pauser.paused.Load() || falseResumes.Load() != 1 || pauser.resumed.Load() != 1 {
			t.Fatalf("expected false interruption resume: paused=%v resumes=%d", pauser.paused.Load(), falseResumes.Load())
		}

		// 2. Real interruption with substantive words confirms immediately.
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = p.QueueFrame(t.Context(), frames.NewTranscriptionFrame("Wait, cancel that order please.", "u1", "en"), pipeline.Downstream)
		synctest.Wait()
		if confirms.Load() != 1 {
			t.Fatalf("expected confirmed interruption count=1, got %d", confirms.Load())
		}
	})
}

func TestDynamicEndpointingUserTurnLimitAndBoundedSpeculation(t *testing.T) {
	de := turns.NewDynamicEndpointing(300*time.Millisecond, 2300*time.Millisecond, 0.5)
	highProbDelay := de.ObserveProbability(1.0)
	if highProbDelay != 300*time.Millisecond {
		t.Fatalf("highProbDelay = %v, want 300ms", highProbDelay)
	}
	// Dropping probability to 0 moves EMA to 0.5 -> midpoint 1300ms.
	midDelay := de.ObserveProbability(0.0)
	if midDelay != 1300*time.Millisecond {
		t.Fatalf("midDelay = %v, want 1300ms", midDelay)
	}

	limit := turns.NewUserTurnLimitStrategy(5, 10*time.Second)
	t0 := time.Unix(1000, 0)
	if limit.Observe(frames.NewTranscriptionFrame("one two three", "u1", "en"), t0) {
		t.Fatalf("3 words should not hit limit 5")
	}
	if !limit.Observe(frames.NewTranscriptionFrame("four five", "u1", "en"), t0.Add(time.Second)) {
		t.Fatalf("5 cumulative words should trigger limit")
	}
	// Reset on BotStartedSpeakingFrame.
	if limit.Observe(frames.NewBotStartedSpeakingFrame(), t0.Add(2*time.Second)) {
		t.Fatalf("BotStartedSpeakingFrame should reset limit")
	}
	if limit.Observe(frames.NewTranscriptionFrame("fresh", "u1", "en"), t0.Add(3*time.Second)) {
		t.Fatalf("fresh turn after reset should not trigger limit")
	}

	// Bounded SpeculationGate retries.
	gate := turns.NewSpeculationGate(turns.WithMaxRetries(2), turns.WithMaxSpeechDuration(5*time.Second))
	if !gate.TryBeginSpeculation(t0) {
		t.Fatalf("1st speculation attempt should be permitted")
	}
	if !gate.TryBeginSpeculation(t0.Add(time.Millisecond)) {
		t.Fatalf("2nd speculation attempt should be permitted")
	}
	if gate.TryBeginSpeculation(t0.Add(2 * time.Millisecond)) {
		t.Fatalf("3rd attempt should be rejected by MaxRetries=2")
	}
	// Exceeding MaxSpeechDuration also rejects speculation.
	gateDur := turns.NewSpeculationGate(turns.WithMaxRetries(5), turns.WithMaxSpeechDuration(2*time.Second))
	if !gateDur.TryBeginSpeculation(t0) {
		t.Fatalf("initial speculation should succeed")
	}
	if gateDur.TryBeginSpeculation(t0.Add(3 * time.Second)) {
		t.Fatalf("speculation beyond MaxSpeechDuration=2s should be rejected")
	}
}

// Ported edge cases from livekit-agents tests/test_agent_interruptions.py and tests/test_user_turn.py.
func TestFalseInterruptionBoundaryAndTurnLimitEdgeCases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pauser := &fakePauser{}
		pauser.speaking.Store(true)
		var confirms atomic.Int32

		opts := turns.DefaultInterruptionOptions()
		opts.FalseInterruptionTimeout = 100 * time.Millisecond
		opts.BackchannelBoundaryStart = 50 * time.Millisecond
		opts.BackchannelBoundaryEnd = 80 * time.Millisecond

		guard := turns.NewFalseInterruptionGuard(opts, pauser, nil, func() { confirms.Add(1) })
		p := pipeline.New(guard)
		_ = p.Start(t.Context())
		defer func() { _ = p.Stop(context.Background()) }()

		// 1. After BackchannelBoundaryStart (50ms) elapses, even a 1-word "yeah" confirms interruption.
		_ = p.QueueFrame(t.Context(), frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		time.Sleep(80 * time.Millisecond)
		synctest.Wait()

		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTranscriptionFrame("yeah", "u1", "en"), pipeline.Downstream)
		synctest.Wait()
		if confirms.Load() != 1 {
			t.Fatalf("speech outside backchannel start boundary should confirm interruption, got %d", confirms.Load())
		}

		// 2. BackchannelBoundaryEnd is active immediately after BotStoppedSpeakingFrame and expires after 80ms.
		_ = p.QueueFrame(t.Context(), frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		if !guard.IsInBackchannelBoundary(time.Now()) {
			t.Fatalf("expected to be inside BackchannelBoundaryEnd right after BotStoppedSpeakingFrame")
		}
		time.Sleep(100 * time.Millisecond)
		if guard.IsInBackchannelBoundary(time.Now()) {
			t.Fatalf("expected BackchannelBoundaryEnd to expire after 100ms")
		}
	})

	// DynamicEndpointing clamps out-of-range probabilities and supports Reset().
	de := turns.NewDynamicEndpointing(300*time.Millisecond, 2300*time.Millisecond, 0.9)
	if d := de.ObserveProbability(5.0); d != 300*time.Millisecond {
		t.Fatalf("clamped prob>1 = %v, want 300ms", d)
	}
	de.Reset()
	if d := de.ObserveProbability(-2.0); d != 2300*time.Millisecond {
		t.Fatalf("clamped prob<0 after Reset = %v, want 2300ms", d)
	}

	// UserTurnLimitStrategy triggers on MaxDuration across UserStoppedSpeakingFrame without resetting.
	limit := turns.NewUserTurnLimitStrategy(100, 5*time.Second)
	t0 := time.Unix(2000, 0)
	if limit.Observe(frames.NewUserStartedSpeakingFrame(), t0) {
		t.Fatalf("start should not hit duration limit")
	}
	if limit.Observe(frames.NewUserStoppedSpeakingFrame(), t0.Add(2*time.Second)) {
		t.Fatalf("2s < 5s should not hit limit")
	}
	if !limit.Observe(frames.NewTranscriptionFrame("still talking", "u1", "en"), t0.Add(6*time.Second)) {
		t.Fatalf("6s >= 5s across consecutive user turns should trigger MaxDuration limit")
	}
}
