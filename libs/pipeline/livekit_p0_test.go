package pipeline_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestOutputTransportPauseResumeAndRemainingDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var writtenBytes int
		ot := pipeline.NewBaseOutputTransport("Out", pipeline.OutputTransportConfig{
			SampleRate:    16000,
			NumChannels:   1,
			ChunkDuration: 20 * time.Millisecond,
			StopThreshold: 100 * time.Millisecond,
			WriteAudio: func(_ context.Context, pcm []byte, _, _ int) error {
				mu.Lock()
				writtenBytes += len(pcm)
				mu.Unlock()
				return nil
			},
		})
		p := pipeline.New(ot)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		// Enqueue 100ms of audio (3200 bytes at 16kHz mono PCM16).
		_ = p.QueueFrame(t.Context(), frames.NewOutputAudioRawFrame(make([]byte, 3200), 16000, 1), pipeline.Downstream)
		synctest.Wait()

		if rem := ot.RemainingAudioDuration(); rem != 100*time.Millisecond {
			t.Fatalf("RemainingAudioDuration = %v, want 100ms", rem)
		}

		// Pause playback before the first tick; advance 60ms -> nothing transmitted.
		ot.PausePlayback()
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		if writtenBytes != 0 {
			t.Fatalf("expected 0 bytes while paused, got %d", writtenBytes)
		}
		mu.Unlock()

		// Resume playback -> full 3200 bytes drain smoothly.
		ot.ResumePlayback()
		time.Sleep(120 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if writtenBytes != 3200 {
			t.Fatalf("writtenBytes = %d after resume, want 3200", writtenBytes)
		}
	})
}

func TestBoundedSetAndTypedOpsQueue(t *testing.T) {
	set := pipeline.NewBoundedSet[int](3)
	for i := 1; i <= 3; i++ {
		if !set.Add(i) {
			t.Fatalf("expected %d to be newly added", i)
		}
	}
	if set.Add(2) {
		t.Fatalf("expected duplicate 2 to return false")
	}
	// Adding 4 evicts oldest key 1.
	if !set.Add(4) || set.Len() != 3 || set.Contains(1) || !set.Contains(4) {
		t.Fatalf("eviction mismatch: len=%d has1=%v has4=%v", set.Len(), set.Contains(1), set.Contains(4))
	}

	q := pipeline.NewTypedOpsQueue[int](pipeline.OpsQueueConfig{FlushOnStop: true})
	q.Start()
	var mu sync.Mutex
	var got []int
	for i := range 20 {
		q.Enqueue(func(v int) {
			mu.Lock()
			got = append(got, v)
			mu.Unlock()
		}, i)
	}
	<-q.Stop()
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 20 || got[0] != 0 || got[19] != 19 {
		t.Fatalf("unexpected FIFO order: len=%d", len(got))
	}
}

func TestFallbackProcessorFirstTokenTimeoutStickyAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var primaryHealthy atomic.Bool
		var availEvents []string
		var mu sync.Mutex

		fp, err := pipeline.NewFallbackProcessor("LLMFallback", pipeline.FallbackConfig{
			AttemptTimeout:    200 * time.Millisecond,
			FirstTokenTimeout: 40 * time.Millisecond,
			Sticky:            true,
			RecoveryInterval:  50 * time.Millisecond,
			OnAvailabilityChanged: func(name string, avail bool) {
				mu.Lock()
				state := "down"
				if avail {
					state = "up"
				}
				availEvents = append(availEvents, name+":"+state)
				mu.Unlock()
			},
		},
			pipeline.FallbackCandidate{
				Name: "primary",
				Execute: func(ctx context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					if !primaryHealthy.Load() {
						// Hang past FirstTokenTimeout to simulate a stalled stream.
						<-ctx.Done()
						return ctx.Err()
					}
					return emit(frames.NewLLMTextFrame("from-primary"))
				},
				Probe: func(_ context.Context) error {
					if primaryHealthy.Load() {
						return nil
					}
					return errors.New("still unhealthy")
				},
			},
			pipeline.FallbackCandidate{
				Name: "backup",
				Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					return emit(frames.NewLLMTextFrame("from-backup"))
				},
			},
		)
		if err != nil {
			t.Fatalf("NewFallbackProcessor: %v", err)
		}

		var got []string
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.LLMTextFrame); ok && dir == pipeline.Downstream {
				mu.Lock()
				got = append(got, tf.Text)
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(fp, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		// 1. Primary stalls -> FirstTokenTimeout fires -> fails over to backup.
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("req1"), pipeline.Downstream)
		time.Sleep(80 * time.Millisecond)
		synctest.Wait()

		if fp.ActiveProvider() != "backup" || fp.IsAvailable(0) {
			t.Fatalf("expected active=backup and primary unavailable, got active=%s avail0=%v", fp.ActiveProvider(), fp.IsAvailable(0))
		}

		// 2. Primary recovers -> probe restores availability, Sticky keeps backup active.
		primaryHealthy.Store(true)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		if !fp.IsAvailable(0) {
			t.Fatalf("expected primary to recover via background probe")
		}
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("req2"), pipeline.Downstream)
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if len(got) != 2 || got[0] != "from-backup" || got[1] != "from-backup" {
			t.Fatalf("expected sticky backup responses, got = %v", got)
		}
		if len(availEvents) < 2 || availEvents[0] != "primary:down" || availEvents[1] != "primary:up" {
			t.Fatalf("unexpected availability events: %v", availEvents)
		}
	})
}

// Ported edge cases from livekit-agents tests/test_llm_fallback.py and livekit pkg/utils/opsqueue.go.
func TestFallbackProcessorRetryAfterOutputAndNonStickyRecovery(t *testing.T) {
	t.Run("RetryOnChunkSent=false prevents duplicate output after first chunk", func(t *testing.T) {
		var backupCalls atomic.Int32
		fp, err := pipeline.NewFallbackProcessor("NoReplay", pipeline.FallbackConfig{
			RetryOnChunkSent: false,
		},
			pipeline.FallbackCandidate{
				Name: "primary",
				Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					_ = emit(frames.NewLLMTextFrame("partial-"))
					return errors.New("stream reset mid-sentence")
				},
			},
			pipeline.FallbackCandidate{
				Name: "backup",
				Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					backupCalls.Add(1)
					return emit(frames.NewLLMTextFrame("duplicate"))
				},
			},
		)
		if err != nil {
			t.Fatalf("NewFallbackProcessor: %v", err)
		}

		var mu sync.Mutex
		var gotText []string
		var gotErrors int
		src := pipeline.FuncProcessor("Src", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if _, ok := f.(*frames.ErrorFrame); ok && dir == pipeline.Upstream {
				mu.Lock()
				gotErrors++
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.LLMTextFrame); ok && dir == pipeline.Downstream {
				mu.Lock()
				gotText = append(gotText, tf.Text)
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(src, fp, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("hi"), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())

		if backupCalls.Load() != 0 {
			t.Fatalf("backup should not be invoked after chunk was emitted when RetryOnChunkSent=false, calls=%d", backupCalls.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(gotText) != 1 || gotText[0] != "partial-" || gotErrors != 1 {
			t.Fatalf("gotText=%v gotErrors=%d, want [partial-] and 1 error", gotText, gotErrors)
		}
	})

	t.Run("RetryOnChunkSent=true replays on backup after mid-stream failure", func(t *testing.T) {
		fp, err := pipeline.NewFallbackProcessor("Replay", pipeline.FallbackConfig{
			RetryOnChunkSent: true,
		},
			pipeline.FallbackCandidate{
				Name: "primary",
				Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					_ = emit(frames.NewLLMTextFrame("partial-"))
					return errors.New("stream reset")
				},
			},
			pipeline.FallbackCandidate{
				Name: "backup",
				Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
					return emit(frames.NewLLMTextFrame("backup-full"))
				},
			},
		)
		if err != nil {
			t.Fatalf("NewFallbackProcessor: %v", err)
		}
		var mu sync.Mutex
		var got []string
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.LLMTextFrame); ok && dir == pipeline.Downstream {
				mu.Lock()
				got = append(got, tf.Text)
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})
		p := pipeline.New(fp, tap)
		_ = p.Start(t.Context())
		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("hi"), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())

		mu.Lock()
		defer mu.Unlock()
		if len(got) != 2 || got[1] != "backup-full" {
			t.Fatalf("expected failover replay on backup, got=%v", got)
		}
	})

	t.Run("non-sticky mode switches back to recovered primary", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var primaryOK atomic.Bool
			fp, err := pipeline.NewFallbackProcessor("NonSticky", pipeline.FallbackConfig{
				Sticky:           false,
				RecoveryInterval: 30 * time.Millisecond,
			},
				pipeline.FallbackCandidate{
					Name: "primary",
					Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
						if !primaryOK.Load() {
							return errors.New("down")
						}
						return emit(frames.NewLLMTextFrame("primary"))
					},
					Probe: func(_ context.Context) error {
						if primaryOK.Load() {
							return nil
						}
						return errors.New("still down")
					},
				},
				pipeline.FallbackCandidate{
					Name: "backup",
					Execute: func(_ context.Context, _ frames.Frame, emit func(frames.Frame) error) error {
						return emit(frames.NewLLMTextFrame("backup"))
					},
				},
			)
			if err != nil {
				t.Fatalf("NewFallbackProcessor: %v", err)
			}
			var mu sync.Mutex
			var got []string
			tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
				if tf, ok := f.(*frames.LLMTextFrame); ok && dir == pipeline.Downstream {
					mu.Lock()
					got = append(got, tf.Text)
					mu.Unlock()
				}
				return bp.PushFrame(ctx, f, dir)
			})
			p := pipeline.New(fp, tap)
			_ = p.Start(t.Context())
			defer func() { _ = p.Stop(context.Background()) }()

			_ = p.QueueFrame(t.Context(), frames.NewTextFrame("r1"), pipeline.Downstream)
			synctest.Wait()

			primaryOK.Store(true)
			time.Sleep(60 * time.Millisecond)
			synctest.Wait()

			_ = p.QueueFrame(t.Context(), frames.NewTextFrame("r2"), pipeline.Downstream)
			synctest.Wait()

			mu.Lock()
			defer mu.Unlock()
			if len(got) != 2 || got[0] != "backup" || got[1] != "primary" {
				t.Fatalf("non-sticky recovery routing = %v, want [backup primary]", got)
			}
		})
	})
}

func TestBoundedSetReinsertAndOpsQueueIdempotentStop(t *testing.T) {
	set := pipeline.NewBoundedSet[int](2)
	set.Add(1)
	set.Add(2)
	set.Add(3) // evicts 1
	// Evicted key 1 can be added again as fresh.
	if !set.Add(1) || set.Contains(2) || !set.Contains(3) || !set.Contains(1) {
		t.Fatalf("unexpected BoundedSet wraparound state")
	}

	q := pipeline.NewTypedOpsQueue[int](pipeline.OpsQueueConfig{FlushOnStop: false})
	q.Start()
	done1 := q.Stop()
	done2 := q.Stop()
	<-done1
	<-done2
}
