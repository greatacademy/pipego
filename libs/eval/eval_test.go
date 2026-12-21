package eval_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
)

// source: tests/test_evals_scenario.py, tests/test_evals_judge.py
func TestRunScenarioPassesAndFailsAssertions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bot := pipeline.FuncProcessor("MockBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Echo: "+strings.ToUpper(tf.Text)), pipeline.Downstream)
				return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		scenario := eval.Scenario{
			Name: "greeting-check",
			Turns: []eval.Turn{
				{
					UserText: "hello pipego",
					Assertions: []eval.Assertion{
						{Contains: "HELLO PIPEGO"},
						{NotContains: "error"},
						{MatchRegex: `^Echo: `},
					},
				},
			},
		}

		report, err := eval.RunScenario(t.Context(), scenario, bot)
		if err != nil {
			t.Fatalf("RunScenario: %v", err)
		}
		if !report.Passed {
			t.Fatalf("expected scenario to pass, got = %+v", report)
		}

		var jsonl bytes.Buffer
		if err := eval.WriteJSONL(&jsonl, []*eval.Report{report}); err != nil {
			t.Fatalf("WriteJSONL: %v", err)
		}
		if !strings.Contains(jsonl.String(), `"greeting-check"`) {
			t.Fatalf("unexpected JSONL output: %s", jsonl.String())
		}
	})
}

func TestParseScenariosYAML(t *testing.T) {
	raw := []byte(`
scenarios:
  - name: order-status
    turns:
      - user_text: "Where is my package?"
        assertions:
          - contains: "order"
`)
	scenarios, err := eval.ParseScenariosYAML(raw)
	if err != nil {
		t.Fatalf("ParseScenariosYAML: %v", err)
	}
	if len(scenarios) != 1 || scenarios[0].Name != "order-status" || len(scenarios[0].Turns) != 1 {
		t.Fatalf("unexpected parsed scenarios: %+v", scenarios)
	}
}

func TestJudgeHookAndRemoteWebSocketScenario(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var msg rtvi.Message
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			switch msg.Type {
			case "client-ready":
				b, _ := json.Marshal(rtvi.NewMessage("bot-ready", map[string]any{"version": "1.0.0"}))
				_ = conn.Write(r.Context(), ws.MessageText, b)
			case "send-text":
				b1, _ := json.Marshal(rtvi.NewMessage("bot-llm-text", map[string]any{"text": "Your order #42 is on the way!"}))
				b2, _ := json.Marshal(rtvi.NewMessage("bot-llm-stopped", nil))
				_ = conn.Write(r.Context(), ws.MessageText, b1)
				_ = conn.Write(r.Context(), ws.MessageText, b2)
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	scenario := eval.Scenario{
		Name: "remote-order-check",
		Turns: []eval.Turn{
			{
				UserText: "Where is order 42?",
				Assertions: []eval.Assertion{
					{Contains: "#42"},
					{JudgeCriteria: "Politely confirms order status"},
				},
			},
		},
	}

	judgeCalled := false
	report, err := eval.RunRemoteWebSocketScenario(t.Context(), wsURL, scenario, eval.WithJudge(
		func(_ context.Context, _, botText, _ string) (bool, string, error) {
			judgeCalled = true
			return strings.Contains(botText, "on the way"), "confirmed", nil
		},
	))
	if err != nil {
		t.Fatalf("RunRemoteWebSocketScenario: %v", err)
	}
	if !judgeCalled {
		t.Fatalf("expected WithJudge hook to be called")
	}
	if !report.Passed {
		t.Fatalf("expected remote scenario to pass, got %+v", report)
	}
}

// source: tests/test_evals_suite.py, tests/test_evals_conversation.py
func TestRunSuiteAndConversationRecorder(t *testing.T) {
	scenarios := []eval.Scenario{
		{Name: "s1", Turns: []eval.Turn{{UserText: "alpha", Assertions: []eval.Assertion{{Contains: "ALPHA"}}}}},
		{Name: "s2", Turns: []eval.Turn{{UserText: "beta", Assertions: []eval.Assertion{{Contains: "BETA"}}}}},
	}
	sr, err := eval.RunSuite(t.Context(), scenarios, 2, func(_ eval.Scenario) []pipeline.Processor {
		return []pipeline.Processor{
			pipeline.FuncProcessor("Echo", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
				if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
					_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = bp.PushFrame(ctx, frames.NewLLMTextFrame(strings.ToUpper(tf.Text)), pipeline.Downstream)
					return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				}
				return bp.PushFrame(ctx, f, dir)
			}),
		}
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if sr.Total != 2 || sr.Passed != 2 || sr.Failed != 0 {
		t.Fatalf("unexpected suite report: %+v", sr)
	}

	rec := eval.NewConversationRecorder()
	p := pipeline.New(pipeline.FuncProcessor("Bot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
			_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Reply: "+tf.Text), pipeline.Downstream)
			return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}
		return bp.PushFrame(ctx, f, dir)
	}))
	p.SetObservers([]pipeline.Observer{rec})
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewTranscriptionFrame("hello", "u1", "en"), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	_ = p.Stop(context.Background())

	entries := rec.Entries()
	if len(entries) != 2 || entries[0].Role != "user" || entries[1].Role != "assistant" {
		t.Fatalf("unexpected conversation entries: %+v", entries)
	}
}
