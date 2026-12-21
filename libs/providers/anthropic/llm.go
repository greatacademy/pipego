package anthropic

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

const defaultBaseURL = "https://api.anthropic.com/v1"

// Config configures an Anthropic Claude streaming LLM processor.
type Config struct {
	APIKey              string
	Model               string
	MaxTokens           int
	ThinkingBudget      int  // optional extended thinking token budget (>0 enables thinking)
	EnablePromptCaching bool // attaches ephemeral cache_control to system blocks
	BaseURL             string
	HTTPClient          *http.Client
}

// LLMService streams Claude Messages completions with tool calling.
type LLMService struct {
	*pipeline.BaseProcessor
	cfg    Config
	client *http.Client
}

// NewLLMService creates an Anthropic LLMService processor.
func NewLLMService(cfg Config) *LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "claude-sonnet-4-20250514"
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 1024
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	s := &LLMService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("AnthropicLLMService", s.handleFrame)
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
		if err := s.runMessages(turnCtx, cf.Context); err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "anthropic completion failed", err, false)
		}
	})
	return nil
}

func (s *LLMService) runMessages(ctx context.Context, lctx *llm.Context) error {
	start := time.Now()
	var systemParts []string
	var apiMsgs []map[string]any
	for _, m := range lctx.Messages() {
		switch m.Role {
		case llm.RoleSystem:
			systemParts = append(systemParts, m.Content)
		case llm.RoleUser:
			if len(m.Parts) > 0 {
				blocks := make([]map[string]any, 0, len(m.Parts))
				for _, p := range m.Parts {
					switch p.Type {
					case "text":
						blocks = append(blocks, map[string]any{"type": "text", "text": p.Text})
					case "image_base64":
						mime := p.MIMEType
						if mime == "" {
							mime = "image/jpeg"
						}
						blocks = append(blocks, map[string]any{
							"type": "image",
							"source": map[string]any{
								"type":       "base64",
								"media_type": mime,
								"data":       p.Data,
							},
						})
					case "image_url":
						blocks = append(blocks, map[string]any{
							"type":   "image",
							"source": map[string]any{"type": "url", "url": p.URL},
						})
					}
				}
				apiMsgs = append(apiMsgs, map[string]any{"role": "user", "content": blocks})
			} else {
				apiMsgs = append(apiMsgs, map[string]any{"role": "user", "content": m.Content})
			}
		case llm.RoleAssistant:
			apiMsgs = append(apiMsgs, map[string]any{"role": "assistant", "content": m.Content})
		case llm.RoleTool:
			apiMsgs = append(apiMsgs, map[string]any{
				"role": "user",
				"content": []map[string]any{{
					"type":        "tool_result",
					"tool_use_id": m.ToolCallID,
					"content":     m.Content,
				}},
			})
		}
	}

	reqBody := map[string]any{
		"model":      s.cfg.Model,
		"max_tokens": s.cfg.MaxTokens,
		"messages":   apiMsgs,
		"stream":     true,
	}
	if len(systemParts) > 0 {
		if s.cfg.EnablePromptCaching {
			reqBody["system"] = []map[string]any{{
				"type":          "text",
				"text":          strings.Join(systemParts, "\n"),
				"cache_control": map[string]string{"type": "ephemeral"},
			}}
		} else {
			reqBody["system"] = strings.Join(systemParts, "\n")
		}
	}
	if s.cfg.ThinkingBudget > 0 {
		reqBody["thinking"] = map[string]any{
			"type":          "enabled",
			"budget_tokens": s.cfg.ThinkingBudget,
		}
	}
	if schemas := lctx.ToolSchemas(); len(schemas) > 0 {
		tools := make([]map[string]any, 0, len(schemas))
		for _, ts := range schemas {
			params := ts.Parameters
			if params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			tools = append(tools, map[string]any{
				"name":         ts.Name,
				"description":  ts.Description,
				"input_schema": params,
			})
		}
		reqBody["tools"] = tools
	}

	raw, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/messages"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	if s.cfg.APIKey != "" {
		req.Header.Set("x-api-key", s.cfg.APIKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("anthropic request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("anthropic status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
	defer func() {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	}()

	type partialTool struct {
		id   string
		name string
		args strings.Builder
	}
	toolsByIdx := map[int]*partialTool{}
	var toolOrder []int

	gotFirst := false
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		var ev struct {
			Type         string `json:"type"`
			Index        int    `json:"index"`
			ContentBlock struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content_block"`
			Delta struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				Thinking    string `json:"thinking"`
				PartialJSON string `json:"partial_json"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &ev) != nil {
			continue
		}
		if ev.Usage != nil && (ev.Usage.InputTokens > 0 || ev.Usage.OutputTokens > 0) {
			_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
				Kind:      frames.MetricsKindLLMUsage,
				Processor: s.Name(),
				Model:     s.cfg.Model,
				PromptTok: ev.Usage.InputTokens,
				ComplTok:  ev.Usage.OutputTokens,
			}), pipeline.Downstream)
		}
		switch ev.Type {
		case "content_block_start":
			if ev.ContentBlock.Type == "tool_use" {
				toolsByIdx[ev.Index] = &partialTool{
					id:   ev.ContentBlock.ID,
					name: ev.ContentBlock.Name,
				}
				toolOrder = append(toolOrder, ev.Index)
			}
		case "content_block_delta":
			switch ev.Delta.Type {
			case "thinking_delta":
				if ev.Delta.Thinking != "" {
					if err := s.PushFrame(ctx, frames.NewLLMThoughtFrame(ev.Delta.Thinking), pipeline.Downstream); err != nil {
						return err
					}
				}
			case "text_delta":
				if ev.Delta.Text != "" {
					if !gotFirst {
						gotFirst = true
						_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
							Kind:      frames.MetricsKindTTFB,
							Processor: s.Name(),
							Model:     s.cfg.Model,
							Value:     time.Since(start).Seconds(),
						}), pipeline.Downstream)
					}
					if err := s.PushFrame(ctx, frames.NewLLMTextFrame(ev.Delta.Text), pipeline.Downstream); err != nil {
						return err
					}
				}
			case "input_json_delta":
				if pt, ok := toolsByIdx[ev.Index]; ok {
					pt.args.WriteString(ev.Delta.PartialJSON)
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	for _, idx := range toolOrder {
		pt := toolsByIdx[idx]
		var parsed map[string]any
		if rawArgs := strings.TrimSpace(pt.args.String()); rawArgs != "" {
			_ = json.Unmarshal([]byte(rawArgs), &parsed)
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(pt.name, pt.id, parsed), pipeline.Downstream)
		res, callErr := lctx.InvokeTool(ctx, pt.name, parsed)
		if callErr != nil {
			res = map[string]string{"error": callErr.Error()}
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(pt.name, pt.id, parsed, res, true), pipeline.Downstream)
	}
	return nil
}
