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
}
