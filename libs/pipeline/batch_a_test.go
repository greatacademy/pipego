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

// source: tests/test_base_input_transport.py, tests/test_video_in_sources.py
func TestBaseInputTransportEchoGateAndVideoThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		it := pipeline.NewBaseInputTransport("In", pipeline.InputTransportConfig{
			SampleRate:         16000,
			MuteWhileBotSpeaks: true,
			VideoInMaxFPS:      10, // min 100ms between frames
		})

		var mu sync.Mutex
		var audioCount, videoCount int
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				mu.Lock()
				switch f.(type) {
				case *frames.InputAudioRawFrame:
					audioCount++
				case *frames.InputImageRawFrame:
					videoCount++
				}
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(it, tap)
		if err := p.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		// Unmuted audio passes.
		_ = it.PushAudio(ctx, []byte{1, 2}, 16000, 1)
		// Bot starts speaking -> audio muted.
		_ = p.QueueFrame(ctx, frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = it.PushAudio(ctx, []byte{3, 4}, 16000, 1)
		// Bot stops speaking -> audio passes again.
		_ = p.QueueFrame(ctx, frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = it.PushAudio(ctx, []byte{5, 6}, 16000, 1)

		// Video throttled to 10 FPS: 2 immediate pushes -> only 1 passes; after 120ms -> 2nd passes.
		_ = it.PushVideo(ctx, []byte{9, 9}, 320, 240, "RGB")
		_ = it.PushVideo(ctx, []byte{8, 8}, 320, 240, "RGB")
		time.Sleep(120 * time.Millisecond)
		_ = it.PushVideo(ctx, []byte{7, 7}, 320, 240, "RGB")
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if audioCount != 2 {
			t.Fatalf("audioCount = %d, want 2", audioCount)
		}
		if videoCount != 2 {
			t.Fatalf("videoCount = %d, want 2", videoCount)
		}
	})
}

// source: tests/test_gated_llm_context.py
func TestGatedAggregatorBuffersUntilOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := pipeline.NewGatedAggregator(
			func(f frames.Frame) bool { _, ok := f.(*frames.TextFrame); return ok },
			func(f frames.Frame) bool { _, ok := f.(*frames.UserStoppedSpeakingFrame); return ok },
		)
		var mu sync.Mutex
		var order []string
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				mu.Lock()
				switch v := f.(type) {
				case *frames.TextFrame:
					order = append(order, "text:"+v.Text)
				case *frames.UserStoppedSpeakingFrame:
					order = append(order, "open")
				}
				mu.Unlock()
			}
			return bp.PushFrame(ctx, f, dir)
		})
		p := pipeline.New(gate, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_ = p.QueueFrame(t.Context(), frames.NewTextFrame("buffered"), pipeline.Downstream)
		synctest.Wait()
		_ = p.QueueFrame(t.Context(), frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		_ = p.Stop(context.Background())

		mu.Lock()
		defer mu.Unlock()
		if len(order) != 2 || order[0] != "open" || order[1] != "text:buffered" {
			t.Fatalf("unexpected gate order: %v", order)
		}
	})
}

// source: tests/test_voicemail_detector.py
func TestVoicemailDetectorClassification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got pipeline.VoicemailClassification
		det := pipeline.NewVoicemailDetector(nil, func(_ context.Context, c pipeline.VoicemailClassification, _ string) {
			got = c
		})
		_, err := pipeline.RunTest(t.Context(), []pipeline.Processor{det},
			frames.NewTranscriptionFrame("Hi, you've reached Alex. Please leave a message after the tone.", "u1", "en"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		if got != pipeline.ClassificationVoicemail {
			t.Fatalf("got = %q, want voicemail", got)
		}
	})
}

// source: tests/test_sync_parallel_pipeline.py
func TestSyncParallelPipelineSynchronizesBranches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := pipeline.NewSyncParallelPipeline(
			func(_ context.Context, f frames.Frame) ([]frames.Frame, error) {
				if tf, ok := f.(*frames.TextFrame); ok {
					return []frames.Frame{frames.NewTextFrame("A:" + tf.Text)}, nil
				}
				return []frames.Frame{f}, nil
			},
			func(_ context.Context, f frames.Frame) ([]frames.Frame, error) {
				if tf, ok := f.(*frames.TextFrame); ok {
					return []frames.Frame{frames.NewTextFrame("B:" + tf.Text)}, nil
				}
				return []frames.Frame{f}, nil
			},
		)
		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{sp}, frames.NewTextFrame("hi"))
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var texts []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.TextFrame); ok {
				texts = append(texts, tf.Text)
			}
		}
		if len(texts) != 2 || texts[0] != "A:hi" || texts[1] != "B:hi" {
			t.Fatalf("texts = %v, want [A:hi B:hi]", texts)
		}
	})
}

// source: tests/test_aggregated_frame_sequencer.py
func TestFrameSequencerDelaysFramesDuringAnchor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seq := pipeline.NewFrameSequencer(
			func(f frames.Frame) bool { _, ok := f.(*frames.TTSStartedFrame); return ok },
			func(f frames.Frame) bool { _, ok := f.(*frames.TTSStoppedFrame); return ok },
		)
		res, err := pipeline.RunTest(t.Context(), []pipeline.Processor{seq},
			frames.NewTTSStartedFrame("ctx1"),
			frames.NewTextFrame("after-tts"),
			frames.NewTTSStoppedFrame("ctx1"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var order []string
		for _, f := range res.Downstream {
			switch f.(type) {
			case *frames.TTSStartedFrame:
				order = append(order, "start")
			case *frames.TTSStoppedFrame:
				order = append(order, "stop")
			case *frames.TextFrame:
				order = append(order, "text")
			}
		}
		if len(order) != 3 || order[0] != "start" || order[1] != "stop" || order[2] != "text" {
			t.Fatalf("order = %v, want [start stop text]", order)
		}
	})
}
