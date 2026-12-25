package turns_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/turns"
)

// source: tests/test_user_mute_strategy.py
func TestUserMuteStrategies(t *testing.T) {
	firstBot := turns.NewMuteUntilFirstBotCompleteStrategy()
	if !firstBot.ShouldMute(frames.NewInputAudioRawFrame(nil, 16000, 1)) {
		t.Fatalf("expected mute before first bot utterance completes")
	}
	if firstBot.ShouldMute(frames.NewBotStoppedSpeakingFrame()) {
		t.Fatalf("BotStoppedSpeakingFrame should unmute")
	}
	if firstBot.ShouldMute(frames.NewInputAudioRawFrame(nil, 16000, 1)) {
		t.Fatalf("expected unmuted after first bot completion")
	}

	fcMute := turns.NewFunctionCallMuteStrategy()
	if !fcMute.ShouldMute(frames.NewFunctionCallInProgressFrame("fn", "id1", nil)) {
		t.Fatalf("expected muted during in-flight function call")
	}
	if fcMute.ShouldMute(frames.NewFunctionCallResultFrame("fn", "id1", nil, "ok", false)) {
		t.Fatalf("expected unmuted after function call result")
	}
}

// source: tests/test_user_turn_start_strategy.py
func TestMinWordsStartStrategy(t *testing.T) {
	s := turns.MinWordsStartStrategy{MinWords: 3}
	if s.Matches("hello world") {
		t.Fatalf("2 words should not match MinWords=3")
	}
	if !s.Matches("hello brave world") {
		t.Fatalf("3 words should match MinWords=3")
	}

	// CJK characters count individually so Chinese barge-in works without spaces.
	cjk := turns.MinWordsStartStrategy{MinWords: 2}
	if cjk.Matches("嗯") {
		t.Fatalf("single CJK char should not match MinWords=2")
	}
	if !cjk.Matches("暂停一下") {
		t.Fatalf("4 CJK chars should match MinWords=2")
	}
	if got := turns.CountWords("play 盗梦空间!"); got != 5 {
		t.Fatalf("CountWords mixed EN+CJK: got %d, want 5", got)
	}
	if got := turns.CountWords("don't stop"); got != 2 {
		t.Fatalf("CountWords contraction: got %d, want 2", got)
	}

	// Custom WordCounter override.
	custom := turns.MinWordsStartStrategy{
		MinWords:    2,
		WordCounter: func(s string) int { return len(s) },
	}
	if !custom.Matches("hi") {
		t.Fatalf("custom WordCounter should match")
	}
}

// source: tests/test_user_idle_controller.py
func TestUserIdleControllerRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var retries []int
		done := make(chan struct{})

		idle := turns.NewUserIdleController(100*time.Millisecond, func(_ context.Context, retry int) (bool, error) {
			mu.Lock()
			retries = append(retries, retry)
			mu.Unlock()
			if retry >= 2 {
				close(done)
				return false, nil
			}
			return true, nil
		})

		p := pipeline.New(idle)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		time.Sleep(250 * time.Millisecond)
		<-done

		mu.Lock()
		defer mu.Unlock()
		if len(retries) != 2 || retries[0] != 1 || retries[1] != 2 {
			t.Fatalf("retries: got = %v, want = [1 2]", retries)
		}
	})
}

// source: tests/test_speculation_gate.py
func TestSpeculationGateBuffersReleasesAndDiscards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		// Case 1: Release flushes buffered speculative output on UserStoppedSpeakingFrame.
		gate := turns.NewSpeculationGate()
		gate.BeginSpeculation()
		var mu sync.Mutex
		var released []string
		tap := pipeline.NewBaseProcessor("tap", func(_ context.Context, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				if tf, ok := f.(*frames.LLMTextFrame); ok {
					mu.Lock()
					released = append(released, tf.Text)
					mu.Unlock()
				}
			}
			return nil
		})
		p := pipeline.New(gate, tap)
		if err := p.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = p.QueueFrame(ctx, frames.NewLLMTextFrame("speculative-ok"), pipeline.Downstream)
		synctest.Wait()

		mu.Lock()
		if len(released) != 0 {
			t.Fatalf("frame should remain buffered while speculating, got = %v", released)
		}
		mu.Unlock()

		_ = p.QueueFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = p.Stop(context.Background())

		mu.Lock()
		if len(released) != 1 || released[0] != "speculative-ok" {
			t.Fatalf("expected released speculative frame, got = %v", released)
		}
		mu.Unlock()

		// Case 2: UserStartedSpeakingFrame discards buffered speculative output.
		gate2 := turns.NewSpeculationGate()
		gate2.BeginSpeculation()
		var discarded []string
		tap2 := pipeline.NewBaseProcessor("tap2", func(_ context.Context, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				if tf, ok := f.(*frames.LLMTextFrame); ok {
					mu.Lock()
					discarded = append(discarded, tf.Text)
					mu.Unlock()
				}
			}
			return nil
		})
		p2 := pipeline.New(gate2, tap2)
		if err := p2.Start(ctx); err != nil {
			t.Fatalf("Start p2: %v", err)
		}
		_ = p2.QueueFrame(ctx, frames.NewLLMTextFrame("should-discard"), pipeline.Downstream)
		synctest.Wait()
		_ = p2.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = p2.Stop(context.Background())

		mu.Lock()
		if len(discarded) != 0 {
			t.Fatalf("speculative frame should have been discarded, got = %v", discarded)
		}
		mu.Unlock()
	})
}

func TestTurnControllerWithMuteStrategies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		ctrl := turns.NewTurnController(
			nil,
			turns.WithMuteStrategies(turns.NewMuteUntilFirstBotCompleteStrategy()),
		)
		var mu sync.Mutex
		var audioCount int
		tap := pipeline.NewBaseProcessor("tap", func(_ context.Context, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				if _, ok := f.(*frames.InputAudioRawFrame); ok {
					mu.Lock()
					audioCount++
					mu.Unlock()
				}
			}
			return nil
		})
		p := pipeline.New(ctrl, tap)
		if err := p.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		// Dropped while muted (before first bot completion).
		_ = p.QueueFrame(ctx, frames.NewInputAudioRawFrame([]byte{1, 2}, 16000, 1), pipeline.Downstream)
		synctest.Wait()
		mu.Lock()
		if audioCount != 0 {
			t.Fatalf("expected audio dropped while muted, got %d", audioCount)
		}
		mu.Unlock()

		// Unmute via BotStoppedSpeakingFrame.
		_ = p.QueueFrame(ctx, frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = p.QueueFrame(ctx, frames.NewInputAudioRawFrame([]byte{3, 4}, 16000, 1), pipeline.Downstream)
		synctest.Wait()
		_ = p.Stop(context.Background())

		mu.Lock()
		if audioCount != 1 {
			t.Fatalf("expected 1 audio frame after unmute, got %d", audioCount)
		}
		mu.Unlock()
	})
}
