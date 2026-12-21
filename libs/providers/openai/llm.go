package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const defaultBaseURL = "https://api.openai.com/v1"

// LLMConfig configures an OpenAI Chat Completions streaming processor.
type LLMConfig struct {
	APIKey     string
	Model      string
	BaseURL    string
	HTTPClient *http.Client
}

// LLMService streams chat completions (including tool calls) from OpenAI or any
// OpenAI-compatible endpoint.
type LLMService struct {
	*pipeline.BaseProcessor
	cfg    LLMConfig
	client *http.Client
}

// NewLLMService creates an OpenAI LLMService processor.
func NewLLMService(cfg LLMConfig) *LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "gpt-4o-mini"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	s := &LLMService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAILLMService", s.handleFrame)
	return s
}

func (s *LLMService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	cf, ok := frame.(*llm.ContextFrame)
	if !ok {
		return s.PushFrame(ctx, frame, dir)
	}
	s.GoTurn(func(turnCtx context.Context) {
		if err := s.runCompletion(turnCtx, cf.Context); err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "openai llm completion failed", err, false)
		}
	})
	return nil
}

type chatMessage struct {
	Role       string         `json:"role"`
	Content    string         `json:"content,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []chatToolCall `json:"tool_calls,omitempty"`
}

type chatToolCall struct {
	Index    int    `json:"index,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	} `json:"function"`
}

type chatToolDef struct {
	Type     string `json:"type"`
	Function struct {
		Name        string         `json:"name"`
		Description string         `json:"description,omitempty"`
		Parameters  map[string]any `json:"parameters,omitempty"`
	} `json:"function"`
}

type chatRequest struct {
	Model    string        `json:"model"`
	Messages []chatMessage `json:"messages"`
	Tools    []chatToolDef `json:"tools,omitempty"`
	Stream   bool          `json:"stream"`
}

type chatStreamChunk struct {
	Choices []struct {
		Delta struct {
			Content   string         `json:"content"`
			ToolCalls []chatToolCall `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
}

func (s *LLMService) runCompletion(ctx context.Context, lctx *llm.Context) error {
	start := time.Now()
	msgs := lctx.Messages()
	reqMsgs := make([]chatMessage, 0, len(msgs))
	for _, m := range msgs {
		cm := chatMessage{
			Role:       string(m.Role),
			Content:    m.Content,
			ToolCallID: m.ToolCallID,
		}
		for _, tc := range m.ToolCalls {
			argsBytes, _ := json.Marshal(tc.Arguments)
			ctc := chatToolCall{ID: tc.ID, Type: "function"}
			ctc.Function.Name = tc.Name
			ctc.Function.Arguments = string(argsBytes)
			cm.ToolCalls = append(cm.ToolCalls, ctc)
		}
		reqMsgs = append(reqMsgs, cm)
	}

	var tools []chatToolDef
	for _, ts := range lctx.ToolSchemas() {
		td := chatToolDef{Type: "function"}
		td.Function.Name = ts.Name
		td.Function.Description = ts.Description
		td.Function.Parameters = ts.Parameters
		tools = append(tools, td)
	}

	body, err := json.Marshal(chatRequest{
		Model:    s.cfg.Model,
		Messages: reqMsgs,
		Tools:    tools,
		Stream:   true,
	})
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("openai request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("openai status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	if err := s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream); err != nil {
		return err
	}
	defer func() {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	}()

	type partialCall struct {
		id   string
		name string
		args strings.Builder
	}
	toolCalls := map[int]*partialCall{}
	gotFirstToken := false

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			break
		}
		var chunk chatStreamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		delta := chunk.Choices[0].Delta
		if delta.Content != "" {
			if !gotFirstToken {
				gotFirstToken = true
				_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
					Kind:      frames.MetricsKindTTFB,
					Processor: s.Name(),
					Model:     s.cfg.Model,
					Value:     time.Since(start).Seconds(),
				}), pipeline.Downstream)
			}
			if err := s.PushFrame(ctx, frames.NewLLMTextFrame(delta.Content), pipeline.Downstream); err != nil {
				return err
			}
		}
		for _, tc := range delta.ToolCalls {
			pc, ok := toolCalls[tc.Index]
			if !ok {
				pc = &partialCall{}
				toolCalls[tc.Index] = pc
			}
			if tc.ID != "" {
				pc.id = tc.ID
			}
			if tc.Function.Name != "" {
				pc.name = tc.Function.Name
			}
			if tc.Function.Arguments != "" {
				pc.args.WriteString(tc.Function.Arguments)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	for _, pc := range toolCalls {
		var parsed map[string]any
		if raw := strings.TrimSpace(pc.args.String()); raw != "" {
			_ = json.Unmarshal([]byte(raw), &parsed)
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(pc.name, pc.id, parsed), pipeline.Downstream)
		res, callErr := lctx.InvokeTool(ctx, pc.name, parsed)
		if callErr != nil {
			res = map[string]string{"error": callErr.Error()}
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(pc.name, pc.id, parsed, res, true), pipeline.Downstream)
	}

	return nil
}
