package rtvi_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
)

// source: tests/test_rtvi_observer_speaker.py, tests/test_rtvi_observer_metrics.py, tests/test_rtvi_conformance.py
func TestRTVIObserverSpeakerLifecycleAndDeduplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var types []string
		obs := rtvi.NewObserver(func(m rtvi.Message) {
			mu.Lock()
			types = append(types, m.Type)
			mu.Unlock()
		})

		p := pipeline.New(
			pipeline.NewBaseProcessor("Stage1", nil),
			pipeline.NewBaseProcessor("Stage2", nil),
		)
		p.SetObservers([]pipeline.Observer{obs})
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewBotStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewBotStoppedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewMetricsFrame(frames.MetricsData{Kind: frames.MetricsKindTTFB, Value: 0.05}), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
		<-p.Done()

		mu.Lock()
		defer mu.Unlock()
		for _, want := range []string{
			"user-started-speaking",
			"user-stopped-speaking",
			"bot-started-speaking",
			"bot-stopped-speaking",
			"metrics",
		} {
			count := 0
			for _, got := range types {
				if got == want {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("event %q count: got = %d, want = 1 (all=%v)", want, count, types)
			}
		}
		if !slices.Contains(types, "metrics") {
			t.Fatalf("expected metrics RTVI event")
		}
	})
}

func TestRTVIConfigActionsContextAndCustomMessages(t *testing.T) {
	proc := rtvi.NewProcessor(nil)
	var updatedVoice string
	proc.RegisterServiceConfig(rtvi.ServiceConfig{
		Service: "tts",
		Options: []rtvi.ConfigOption{{Name: "voice", Type: "string", Value: "alloy"}},
	}, func(_ context.Context, opts []rtvi.ConfigOption) error {
		for _, o := range opts {
			if o.Name == "voice" {
				updatedVoice, _ = o.Value.(string)
			}
		}
		return nil
	})
	proc.RegisterAction(rtvi.ActionSpec{
		Service:   "tts",
		Action:    "say",
		Arguments: []rtvi.ActionArgument{{Name: "text", Type: "string"}},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return "spoke:" + args["text"].(string), nil
		},
	})
	var appended string
	proc.SetContextAppender(func(_ context.Context, role, content string, _ bool) error {
		appended = role + ":" + content
		return nil
	})
	proc.SetClientMessageHandler(func(_ context.Context, msgType string, data any) (any, error) {
		return map[string]any{"echo_type": msgType, "echo_data": data}, nil
	})

	res, err := pipeline.RunTest(
		t.Context(),
		[]pipeline.Processor{proc},
		frames.NewTransportMessageFrame(rtvi.NewReply("1", "describe-config", nil)),
		frames.NewTransportMessageFrame(rtvi.NewReply("2", "update-config", map[string]any{
			"config": []any{map[string]any{
				"service": "tts",
				"options": []any{map[string]any{"name": "voice", "value": "nova"}},
			}},
		})),
		frames.NewTransportMessageFrame(rtvi.NewReply("3", "describe-actions", nil)),
		frames.NewTransportMessageFrame(rtvi.NewReply("4", "action", map[string]any{
			"service":   "tts",
			"action":    "say",
			"arguments": map[string]any{"text": "hi"},
		})),
		frames.NewTransportMessageFrame(rtvi.NewReply("5", "append-to-context", map[string]any{
			"role":            "user",
			"content":         "seeded prompt",
			"run_immediately": true,
		})),
		frames.NewTransportMessageFrame(rtvi.NewReply("6", "client-message", map[string]any{
			"t": "ping-custom",
			"d": "hello",
		})),
	)
	if err != nil {
		t.Fatalf("RunTest RTVI: %v", err)
	}
	if updatedVoice != "nova" {
		t.Fatalf("expected updatedVoice=nova, got %q", updatedVoice)
	}
	if appended != "user:seeded prompt" {
		t.Fatalf("expected appended context 'user:seeded prompt', got %q", appended)
	}

	var replyTypes []string
	var gotLLMRun bool
	for _, f := range res.Downstream {
		if uf, ok := f.(*frames.TransportMessageUrgentFrame); ok {
			if m, ok := uf.Message.(rtvi.Message); ok {
				replyTypes = append(replyTypes, m.Type)
			}
		}
		if _, ok := f.(*frames.LLMRunFrame); ok {
			gotLLMRun = true
		}
	}
	for _, want := range []string{"config-available", "config", "actions-available", "action-response", "server-message"} {
		if !slices.Contains(replyTypes, want) {
			t.Fatalf("missing RTVI reply %q in %v", want, replyTypes)
		}
	}
	if !gotLLMRun {
		t.Fatal("expected LLMRunFrame after append-to-context with run_immediately=true")
	}
}
