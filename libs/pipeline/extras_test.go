package pipeline_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_filters.py
func TestFrameFilterAndWakeCheckFilter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		onlyLong := pipeline.NewFrameFilter("OnlyLong", func(f frames.Frame) bool {
			if tf, ok := f.(*frames.TextFrame); ok {
				return len(tf.Text) > 3
			}
			return true
		})

		res, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{onlyLong},
			frames.NewTextFrame("hi"),
			frames.NewTextFrame("hello"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var texts []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.TextFrame); ok {
				texts = append(texts, tf.Text)
			}
		}
		if len(texts) != 1 || texts[0] != "hello" {
			t.Fatalf("FrameFilter got = %v, want = [hello]", texts)
		}

		wake := pipeline.NewWakeCheckFilter([]string{"hey pipego"}, 5*time.Second)
		res2, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{wake},
			frames.NewTranscriptionFrame("random chatter", "u1", "en"),
			frames.NewTranscriptionFrame("Hey PipeGo what time is it", "u1", "en"),
			frames.NewTranscriptionFrame("follow up question", "u1", "en"),
		)
		if err != nil {
			t.Fatalf("RunTest wake: %v", err)
		}
		var trs []string
		for _, f := range res2.Downstream {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				trs = append(trs, tf.Text)
			}
		}
		if len(trs) != 2 || trs[0] != "Hey PipeGo what time is it" || trs[1] != "follow up question" {
			t.Fatalf("WakeCheckFilter got = %v", trs)
		}
	})
}

// source: tests/test_service_switcher.py
func TestServiceSwitcherHotSwapsActiveService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svcA := pipeline.FuncProcessor("svcA", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				return bp.PushFrame(ctx, frames.NewTextFrame("A:"+tf.Text), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})
		svcB := pipeline.FuncProcessor("svcB", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				return bp.PushFrame(ctx, frames.NewTextFrame("B:"+tf.Text), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		switcher := pipeline.NewServiceSwitcher(svcA, svcB)
		res, err := pipeline.RunTest(
			t.Context(),
			[]pipeline.Processor{switcher},
			frames.NewTextFrame("one"),
			pipeline.NewSwitchServiceFrame("svcB"),
			frames.NewTextFrame("two"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		var out []string
		for _, f := range res.Downstream {
			if tf, ok := f.(*frames.TextFrame); ok {
				out = append(out, tf.Text)
			}
		}
		if len(out) != 2 || out[0] != "A:one" || out[1] != "B:two" {
			t.Fatalf("ServiceSwitcher got = %v, want = [A:one B:two]", out)
		}
	})
}

// source: tests/test_idle_frame_processor.py
func TestIdleFrameProcessorFiresOnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fired := make(chan struct{}, 1)
		idle := pipeline.NewIdleFrameProcessor(100*time.Millisecond, func(_ context.Context, _ *pipeline.BaseProcessor) error {
			select {
			case fired <- struct{}{}:
			default:
			}
			return nil
		})
		p := pipeline.New(idle)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		time.Sleep(150 * time.Millisecond)
		<-fired
	})
}

// source: tests/test_turn_tracking_observer.py, tests/test_user_bot_latency_observer.py,
// tests/test_error_observer.py, tests/test_function_call_observer.py,
// tests/test_speaking_observer.py, tests/test_startup_timing_observer.py,
// tests/test_service_metrics_observer.py
func TestAllBuiltInObservers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errObs := pipeline.NewErrorObserver(nil)
		var speakChanges int
		var mu sync.Mutex
		speakObs := pipeline.NewSpeakingObserver(func(_, _ bool) {
			mu.Lock()
			speakChanges++
			mu.Unlock()
		})
		latObs := pipeline.NewUserBotLatencyObserver(nil)
		turnObs := pipeline.NewTurnTrackingObserver()
		fcObs := pipeline.NewFunctionCallObserver()
		startObs := pipeline.NewStartupTimingObserver()
		metricsObs := pipeline.NewServiceMetricsObserver()

		p := pipeline.New(pipeline.NewBaseProcessor("Pass", nil))
		p.SetObservers([]pipeline.Observer{
			errObs, speakObs, latObs, turnObs, fcObs, startObs, metricsObs,
		})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		_ = p.QueueFrame(t.Context(), frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("weather", "tc1", nil), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallResultFrame("weather", "tc1", nil, "sunny", false), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewMetricsFrame(frames.MetricsData{Kind: frames.MetricsKindTTFB, Value: 0.08}), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewErrorFrame("warn", errors.New("soft"), false), pipeline.Upstream)
		_ = p.QueueFrame(t.Context(), frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		if len(errObs.Errors()) != 1 {
			t.Fatalf("ErrorObserver got %d errors, want 1", len(errObs.Errors()))
		}
		if len(latObs.Latencies()) != 1 || latObs.Latencies()[0] < 50*time.Millisecond {
			t.Fatalf("UserBotLatencyObserver got = %v", latObs.Latencies())
		}
		if len(turnObs.Turns()) != 1 || turnObs.Turns()[0].Interrupted {
			t.Fatalf("TurnTrackingObserver got = %+v", turnObs.Turns())
		}
		if len(fcObs.History()) != 1 || fcObs.History()[0].Result != "sunny" {
			t.Fatalf("FunctionCallObserver got = %+v", fcObs.History())
		}
		if _, ok := startObs.StartupDuration(); !ok {
			t.Fatalf("StartupTimingObserver did not record startup duration")
		}
		if len(metricsObs.Samples()) != 1 {
			t.Fatalf("ServiceMetricsObserver got %d samples, want 1", len(metricsObs.Samples()))
		}
		mu.Lock()
		if speakChanges != 4 {
			t.Fatalf("SpeakingObserver changes: got = %d, want = 4", speakChanges)
		}
		mu.Unlock()
	})
}
