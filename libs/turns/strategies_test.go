package turns_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/turns"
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
