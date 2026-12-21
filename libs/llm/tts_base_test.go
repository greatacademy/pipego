package llm_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_tts_interruptible_service.py, tests/test_word_timestamp_tracker.py
func TestBaseTTSServiceAggregatesSentencesAndTracksWordTimestamps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var synthesized []string

		tts := llm.NewBaseTTSService("TestTTS", "m1", 24000, func(_ context.Context, text string, emit func([]byte) error) error {
			mu.Lock()
			synthesized = append(synthesized, text)
			mu.Unlock()
			return emit([]byte{1, 2, 3, 4})
		})

		_, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{tts},
			frames.NewLLMFullResponseStartFrame(),
			frames.NewLLMTextFrame("Hello "),
			frames.NewLLMTextFrame("world. "),
			frames.NewLLMTextFrame("How are "),
			frames.NewLLMTextFrame("you"),
			frames.NewLLMFullResponseEndFrame(),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if len(synthesized) != 2 || synthesized[0] != "Hello world." || synthesized[1] != "How are you" {
			t.Fatalf("synthesized sentences: got = %v, want = [Hello world. How are you]", synthesized)
		}
	})

	tracker := llm.NewWordTimestampTracker()
	tracker.Add(
		llm.WordTimestamp{Word: "Hello", Start: 0},
		llm.WordTimestamp{Word: "brave", Start: 200 * time.Millisecond},
		llm.WordTimestamp{Word: "new", Start: 450 * time.Millisecond},
		llm.WordTimestamp{Word: "world", Start: 700 * time.Millisecond},
	)
	if got := tracker.SpokenUntil(300 * time.Millisecond); got != "Hello brave" {
		t.Fatalf("SpokenUntil: got = %q, want = %q", got, "Hello brave")
	}
	tracker.Reset()
	if got := tracker.SpokenUntil(time.Second); got != "" {
		t.Fatalf("expected empty after Reset, got = %q", got)
	}
}
