package eval

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// JudgeFunc evaluates a bot turn against natural-language criteria (for example,
// via an LLM-as-a-Judge provider). Returning passed=false fails the turn with reason.
type JudgeFunc func(ctx context.Context, userText, botText, criteria string) (passed bool, reason string, err error)

// RunConfig holds optional configuration for scenario execution.
type RunConfig struct {
	Judge JudgeFunc
}

// RunOption configures RunScenario or RunRemoteWebSocketScenario.
type RunOption func(*RunConfig)

// WithJudge installs an LLM-as-a-Judge evaluator for Assertion.JudgeCriteria.
func WithJudge(fn JudgeFunc) RunOption {
	return func(c *RunConfig) {
		c.Judge = fn
	}
}

// Assertion checks a single behavioral expectation against a bot turn's output.
type Assertion struct {
	Contains      string             `json:"contains,omitempty" yaml:"contains,omitempty"`
	NotContains   string             `json:"not_contains,omitempty" yaml:"not_contains,omitempty"`
	MatchRegex    string             `json:"match_regex,omitempty" yaml:"match_regex,omitempty"`
	MaxLatencyMs  int64              `json:"max_latency_ms,omitempty" yaml:"max_latency_ms,omitempty"`
	JudgeCriteria string             `json:"judge_criteria,omitempty" yaml:"judge_criteria,omitempty"`
	Custom        func(string) error `json:"-" yaml:"-"`
}

// Turn represents one scripted user utterance and its expected assertions.
type Turn struct {
	UserText   string        `json:"user_text" yaml:"user_text"`
	Timeout    time.Duration `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Assertions []Assertion   `json:"assertions,omitempty" yaml:"assertions,omitempty"`
}

// Scenario defines a multi-turn behavioral evaluation test.
type Scenario struct {
	Name  string `json:"name" yaml:"name"`
	Turns []Turn `json:"turns" yaml:"turns"`
}

// TurnResult records the bot's actual reply, latency, and assertion outcomes.
type TurnResult struct {
	UserText string        `json:"user_text"`
	BotText  string        `json:"bot_text"`
	Latency  time.Duration `json:"latency_ns"`
	Passed   bool          `json:"passed"`
	Failures []string      `json:"failures,omitempty"`
}

// Report summarizes the outcome of running a Scenario.
type Report struct {
	Scenario string       `json:"scenario"`
	Passed   bool         `json:"passed"`
	Turns    []TurnResult `json:"turns"`
}

// RunScenario drives processors through every turn in scenario and evaluates all assertions.
func RunScenario(ctx context.Context, scenario Scenario, processors ...pipeline.Processor) (*Report, error) {
	return RunScenarioWithOptions(ctx, scenario, processors)
}

// RunScenarioWithOptions drives processors through every turn in scenario using opts.
func RunScenarioWithOptions(ctx context.Context, scenario Scenario, processors []pipeline.Processor, opts ...RunOption) (*Report, error) {
	var cfg RunConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	var mu sync.Mutex
	var buf strings.Builder
	turnDone := make(chan string, 8)

	capture := pipeline.FuncProcessor("EvalCapture", func(pctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.LLMFullResponseStartFrame:
				mu.Lock()
				buf.Reset()
				mu.Unlock()
			case *frames.LLMTextFrame:
				mu.Lock()
				buf.WriteString(v.Text)
				mu.Unlock()
			case *frames.LLMFullResponseEndFrame:
				mu.Lock()
				reply := strings.TrimSpace(buf.String())
				buf.Reset()
				mu.Unlock()
				select {
				case turnDone <- reply:
				default:
				}
			}
		}
		return bp.PushFrame(pctx, f, dir)
	})

	all := append(append([]pipeline.Processor(nil), processors...), capture)
	p := pipeline.New(all...)
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if err := p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream); err != nil {
		return nil, err
	}

	report := &Report{
		Scenario: scenario.Name,
		Passed:   true,
		Turns:    make([]TurnResult, 0, len(scenario.Turns)),
	}

	for _, turn := range scenario.Turns {
		start := time.Now()
		_ = p.QueueFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame(turn.UserText, "eval-user", "en"), pipeline.Downstream)
		_ = p.QueueFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)

		timeout := turn.Timeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		timer := time.NewTimer(timeout)
		var botText string
		var timedOut bool
		select {
		case botText = <-turnDone:
			timer.Stop()
		case <-timer.C:
			timedOut = true
		case <-ctx.Done():
			timer.Stop()
			return report, ctx.Err()
		}

		latency := time.Since(start)
		tr := TurnResult{
			UserText: turn.UserText,
			BotText:  botText,
			Latency:  latency,
			Passed:   !timedOut,
		}
		if timedOut {
			tr.Failures = append(tr.Failures, fmt.Sprintf("timed out after %v", timeout))
		} else {
			tr.Failures = evaluateAssertions(ctx, turn.UserText, botText, latency, turn.Assertions, cfg.Judge)
			if len(tr.Failures) > 0 {
				tr.Passed = false
			}
		}
		if !tr.Passed {
			report.Passed = false
		}
		report.Turns = append(report.Turns, tr)
	}

	_ = p.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	return report, nil
}

func evaluateAssertions(ctx context.Context, userText, botText string, latency time.Duration, assertions []Assertion, judge JudgeFunc) []string {
	var failures []string
	lower := strings.ToLower(botText)
	for _, a := range assertions {
		if a.Contains != "" && !strings.Contains(lower, strings.ToLower(a.Contains)) {
			failures = append(failures, fmt.Sprintf("expected response %q to contain %q", botText, a.Contains))
		}
		if a.NotContains != "" && strings.Contains(lower, strings.ToLower(a.NotContains)) {
			failures = append(failures, fmt.Sprintf("expected response %q not to contain %q", botText, a.NotContains))
		}
		if a.MatchRegex != "" {
			re, err := regexp.Compile(a.MatchRegex)
			if err != nil {
				failures = append(failures, fmt.Sprintf("invalid regex %q: %v", a.MatchRegex, err))
			} else if !re.MatchString(botText) {
				failures = append(failures, fmt.Sprintf("expected response %q to match /%s/", botText, a.MatchRegex))
			}
		}
		if a.MaxLatencyMs > 0 && latency.Milliseconds() > a.MaxLatencyMs {
			failures = append(failures, fmt.Sprintf("latency %dms exceeded max %dms", latency.Milliseconds(), a.MaxLatencyMs))
		}
		if a.JudgeCriteria != "" {
			if judge == nil {
				failures = append(failures, fmt.Sprintf("judge_criteria %q requires WithJudge", a.JudgeCriteria))
			} else {
				ok, reason, err := judge(ctx, userText, botText, a.JudgeCriteria)
				if err != nil {
					failures = append(failures, fmt.Sprintf("judge error: %v", err))
				} else if !ok {
					failures = append(failures, fmt.Sprintf("judge rejected (%s): %s", a.JudgeCriteria, reason))
				}
			}
		}
		if a.Custom != nil {
			if err := a.Custom(botText); err != nil {
				failures = append(failures, err.Error())
			}
		}
	}
	return failures
}
