package llm_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestContextSummarizerThresholdAndToolPairPreservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var compressedCount atomic.Int32
	sum := llm.NewContextSummarizer(llm.SummarizerConfig{
		MaxUnsummarizedMessages: 4,
		MinMessagesToKeep:       2,
		Summarize: func(_ context.Context, msgs []llm.Message) (string, error) {
			return "discussed weather and checked forecast", nil
		},
		OnSummarized: func(n int, _ string) {
			compressedCount.Store(int32(n))
		},
	})

	h, err := pipeline.NewHarness(ctx, sum)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	lctx := llm.NewContext(
		llm.Message{Role: llm.RoleSystem, Content: "You are helpful."},
		llm.Message{Role: llm.RoleUser, Content: "Hi"},
		llm.Message{Role: llm.RoleAssistant, Content: "Hello!"},
		llm.Message{Role: llm.RoleUser, Content: "Check Tokyo weather"},
		// Tool call + tool result at the tail: summarizer must not split this pair!
		llm.Message{Role: llm.RoleAssistant, ToolCalls: []llm.ToolCall{{ID: "c1", Name: "weather"}}},
		llm.Message{Role: llm.RoleTool, ToolCallID: "c1", Content: `{"temp":22}`},
	)

	if err := h.Push(ctx, llm.NewContextFrame(lctx)); err != nil {
		t.Fatalf("Push ContextFrame: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && compressedCount.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if sum.Stats().SummariesRun != 1 || compressedCount.Load() != 3 {
		t.Fatalf("unexpected summarizer stats: %+v compressed=%d", sum.Stats(), compressedCount.Load())
	}

	msgs := lctx.Messages()
	if len(msgs) != 4 {
		t.Fatalf("expected 4 messages (system + summary + tool call + tool result), got %d: %+v", len(msgs), msgs)
	}
	if msgs[0].Role != llm.RoleSystem || msgs[0].Content != "You are helpful." {
		t.Fatalf("leading system prompt not preserved: %+v", msgs[0])
	}
	if msgs[1].Role != llm.RoleSystem || msgs[1].Content != "Summary of earlier conversation: discussed weather and checked forecast" {
		t.Fatalf("unexpected summary message: %+v", msgs[1])
	}
	if msgs[2].Role != llm.RoleAssistant || len(msgs[2].ToolCalls) != 1 || msgs[3].Role != llm.RoleTool {
		t.Fatalf("tool call/result pair was split: %+v", msgs[2:])
	}
}

func TestTTSCacheMemoryAndDiskWithBaseTTSService(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var synthCalls atomic.Int32
	memStore := llm.NewMemoryTTSCacheStore(llm.MemoryTTSCacheConfig{MaxEntries: 8})
	var metrics llm.TTSCacheMetrics

	tts := llm.NewBaseTTSService(
		"CachedTTS",
		"test-tts-1",
		16000,
		func(_ context.Context, _ string, emit func([]byte) error) error {
			synthCalls.Add(1)
			return emit([]byte{1, 2, 3, 4, 5, 6, 7, 8})
		},
		llm.WithTTSCache(memStore, "alloy", &metrics),
	)

	h, err := pipeline.NewHarness(ctx, tts)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	// First utterance -> cache miss, provider called once.
	_ = h.Push(ctx, frames.NewTTSSpeakFrame("Welcome to PipeGo!"))
	// Second utterance with different whitespace -> cache hit, provider NOT called again.
	_ = h.Push(ctx, frames.NewTTSSpeakFrame("  Welcome   to PipeGo! "))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := metrics.Snapshot()
		if st.Misses >= 1 && st.Hits >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	st := metrics.Snapshot()
	if synthCalls.Load() != 1 || st.Misses != 1 || st.Hits != 1 || st.BytesServed != 8 {
		t.Fatalf("unexpected memory cache stats: calls=%d stats=%+v", synthCalls.Load(), st)
	}

	// Verify DiskTTSCacheStore persistence across instances.
	dir := t.TempDir()
	disk1, err := llm.NewDiskTTSCacheStore(dir)
	if err != nil {
		t.Fatalf("NewDiskTTSCacheStore: %v", err)
	}
	key := llm.TTSCacheKey("alloy", "tts-1", 16000, "Hello disk")
	disk1.Put(key, []byte{9, 8, 7, 6})

	disk2, err := llm.NewDiskTTSCacheStore(dir)
	if err != nil {
		t.Fatalf("NewDiskTTSCacheStore reload: %v", err)
	}
	got, ok := disk2.Get(key)
	if !ok || len(got) != 4 || got[0] != 9 || got[3] != 6 {
		t.Fatalf("disk cache reload mismatch: ok=%v got=%v", ok, got)
	}
}
