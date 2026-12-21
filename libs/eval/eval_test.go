package eval_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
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
	})
}
