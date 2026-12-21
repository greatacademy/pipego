package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/rtvi"
)

// RunRemoteWebSocketScenario connects to a running PipeGo bot over WebSocket using
// the RTVI protocol, sends each turn's user text, collects the bot's streamed
// response, and evaluates all assertions and optional LLM judge criteria.
func RunRemoteWebSocketScenario(ctx context.Context, wsURL string, scenario Scenario, opts ...RunOption) (*Report, error) {
	var cfg RunConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	conn, _, err := ws.Dial(ctx, wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("dial eval bot: %w", err)
	}
	defer func() { _ = conn.Close(ws.StatusNormalClosure, "eval complete") }()

	readyMsg, _ := json.Marshal(rtvi.NewMessage("client-ready", nil))
	if err := conn.Write(ctx, ws.MessageText, readyMsg); err != nil {
		return nil, fmt.Errorf("send client-ready: %w", err)
	}

	report := &Report{
		Scenario: scenario.Name,
		Passed:   true,
		Turns:    make([]TurnResult, 0, len(scenario.Turns)),
	}

	for _, turn := range scenario.Turns {
		start := time.Now()
		sendMsg, _ := json.Marshal(rtvi.NewMessage("send-text", map[string]any{"content": turn.UserText}))
		if err := conn.Write(ctx, ws.MessageText, sendMsg); err != nil {
			return report, fmt.Errorf("send turn text: %w", err)
		}

		timeout := turn.Timeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		turnCtx, cancel := context.WithTimeout(ctx, timeout)
		var buf strings.Builder
		var timedOut bool
		for {
			_, data, err := conn.Read(turnCtx)
			if err != nil {
				timedOut = true
				break
			}
			var msg rtvi.Message
			if json.Unmarshal(data, &msg) != nil || msg.Label != rtvi.Label {
				continue
			}
			switch msg.Type {
			case "bot-llm-text":
				if m, ok := msg.Data.(map[string]any); ok {
					if t, _ := m["text"].(string); t != "" {
						buf.WriteString(t)
					}
				}
			case "bot-llm-stopped":
				goto turnComplete
			}
		}
	turnComplete:
		cancel()

		botText := strings.TrimSpace(buf.String())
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

	return report, nil
}
