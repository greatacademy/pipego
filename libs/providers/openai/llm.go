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
	APIKey          string
	Model           string
	BaseURL         string
	ReasoningEffort string         // optional: "low", "medium", "high"
	ResponseFormat  map[string]any // optional: structured output / json_object
	ExtraBody       map[string]any // optional extra top-level request fields
	ExtraHeaders    map[string]string
	HTTPClient      *http.Client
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
	Content    any            `json:"content,omitempty"`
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

type chatStreamChunk struct {
	Choices []struct {
		Delta struct {
			Content          string         `json:"content"`
			ReasoningContent string         `json:"reasoning_content"`
			ToolCalls        []chatToolCall `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

func (s *LLMService) runCompletion(ctx context.Context, lctx *llm.Context) error {
	start := time.Now()
	msgs := lctx.Messages()
	reqMsgs := make([]chatMessage, 0, len(msgs))
	for _, m := range msgs {
		var content any = m.Content
		if len(m.Parts) > 0 {
			parts := make([]map[string]any, 0, len(m.Parts))
			for _, p := range m.Parts {
				switch p.Type {
				case "text":
					parts = append(parts, map[string]any{"type": "text", "text": p.Text})
				case "image_url":
					parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": p.URL}})
				case "image_base64":
					mime := p.MIMEType
					if mime == "" {
						mime = "image/jpeg"
					}
					parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": "data:" + mime + ";base64," + p.Data}})
				}
			}
			content = parts
		}
		cm := chatMessage{
			Role:       string(m.Role),
			Content:    content,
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

	reqMap := map[string]any{
		"model":          s.cfg.Model,
		"messages":       reqMsgs,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
	}
	if len(tools) > 0 {
		reqMap["tools"] = tools
	}
	if s.cfg.ReasoningEffort != "" {
		reqMap["reasoning_effort"] = s.cfg.ReasoningEffort
	}
	if s.cfg.ResponseFormat != nil {
		reqMap["response_format"] = s.cfg.ResponseFormat
	}
	for k, v := range s.cfg.ExtraBody {
		reqMap[k] = v
	}

	body, err := json.Marshal(reqMap)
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
	for k, v := range s.cfg.ExtraHeaders {
		req.Header.Set(k, v)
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
		if chunk.Usage != nil && chunk.Usage.TotalTokens > 0 {
			_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
				Kind:      frames.MetricsKindLLMUsage,
				Processor: s.Name(),
				Model:     s.cfg.Model,
				PromptTok: chunk.Usage.PromptTokens,
				ComplTok:  chunk.Usage.CompletionTokens,
			}), pipeline.Downstream)
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		delta := chunk.Choices[0].Delta
		if delta.ReasoningContent != "" {
			if err := s.PushFrame(ctx, frames.NewLLMThoughtFrame(delta.ReasoningContent), pipeline.Downstream); err != nil {
				return err
			}
		}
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
