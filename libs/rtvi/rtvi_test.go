package rtvi_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
)

func TestRTVIProcessorAndObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var readyCalled bool
		proc := rtvi.NewProcessor(func(_ context.Context) error {
			readyCalled = true
			return nil
		})

		var mu sync.Mutex
		var observed []string
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			mu.Lock()
			observed = append(observed, m.Type)
			mu.Unlock()
		})

		p := pipeline.New(proc)
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTransportMessageUrgentFrame(rtvi.NewMessage("client-ready", nil)), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTransportMessageFrame(rtvi.NewMessage("send-text", map[string]any{"content": "hello"})), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		if !readyCalled {
			t.Fatalf("expected onClientReady callback to fire")
		}

		mu.Lock()
		defer mu.Unlock()
		found := false
		for _, typ := range observed {
			if typ == "user-transcription" {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected user-transcription RTVI event, got = %v", observed)
		}
	})
}

// source: tests/test_rtvi_conformance.py
func TestRTVIConformanceFunctionCallAndAudioLevels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		proc := rtvi.NewProcessor(nil)
		var mu sync.Mutex
		observed := map[string]int{}
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			mu.Lock()
			observed[m.Type]++
			mu.Unlock()
		})

		var gotResult *frames.FunctionCallResultFrame
		tap := pipeline.FuncProcessor("tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				if rf, ok := f.(*frames.FunctionCallResultFrame); ok {
					mu.Lock()
					gotResult = rf
					mu.Unlock()
				}
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(proc, tap)
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame([]byte{0x00, 0x40, 0x00, 0x40}, 16000, 1), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("get_time", "c1", map[string]any{"tz": "UTC"}), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTransportMessageFrame(rtvi.NewMessage("llm-function-call-result", map[string]any{
			"function_name": "get_time",
			"tool_call_id":  "c1",
			"arguments":     map[string]any{"tz": "UTC"},
			"result":        "12:00Z",
		})), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		mu.Lock()
		defer mu.Unlock()
		if observed["user-audio-level"] == 0 {
			t.Fatalf("expected user-audio-level RTVI event, got %v", observed)
		}
		if observed["llm-function-call"] == 0 {
			t.Fatalf("expected llm-function-call RTVI event, got %v", observed)
		}
		if gotResult == nil || gotResult.FunctionName != "get_time" || gotResult.ToolCallID != "c1" {
			t.Fatalf("expected FunctionCallResultFrame from client message, got %+v", gotResult)
		}
	})
}
