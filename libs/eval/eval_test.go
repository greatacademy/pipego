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
