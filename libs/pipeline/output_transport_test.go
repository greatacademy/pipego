package pipeline_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_base_output_transport.py
func TestBaseOutputTransportPacingSpeakingAndInterruptFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var chunksWritten int
		var botStarted, botStopped int

		out := pipeline.NewBaseOutputTransport("TestOut", pipeline.OutputTransportConfig{
			SampleRate:    16000,
			NumChannels:   1,
			ChunkDuration: 20 * time.Millisecond,
			StopThreshold: 60 * time.Millisecond,
			WriteAudio: func(_ context.Context, pcm []byte, _, _ int) error {
				mu.Lock()
				chunksWritten++
				mu.Unlock()
				return nil
			},
		})

		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				mu.Lock()
				switch f.(type) {
				case *frames.BotStartedSpeakingFrame:
					botStarted++
				case *frames.BotStoppedSpeakingFrame:
					botStopped++
				}
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(out, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		// 60ms of 16kHz mono PCM16 = 3 chunks of 640 bytes = 1920 bytes.
		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTTSAudioRawFrame(make([]byte, 1920), 16000, 1), pipeline.Downstream)

		// Advance 40ms -> 2 chunks written, bot should be speaking.
		time.Sleep(45 * time.Millisecond)
		synctest.Wait()

		mu.Lock()
		if chunksWritten < 2 || botStarted != 1 || botStopped != 0 {
			t.Fatalf("mid-playback: chunks=%d started=%d stopped=%d", chunksWritten, botStarted, botStopped)
		}
		mu.Unlock()

		// Interrupt immediately -> flushes remaining audio and emits BotStoppedSpeakingFrame.
		_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
		synctest.Wait()

		mu.Lock()
		if botStopped != 1 {
			t.Fatalf("expected BotStoppedSpeakingFrame immediately on interruption, got %d", botStopped)
		}
		writtenAtInterrupt := chunksWritten
		mu.Unlock()

		// Wait another 100ms -> no further audio chunks should be written.
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		mu.Lock()
		if chunksWritten != writtenAtInterrupt {
			t.Fatalf("unplayed audio was not flushed: before=%d after=%d", writtenAtInterrupt, chunksWritten)
		}
		mu.Unlock()
	})
}
