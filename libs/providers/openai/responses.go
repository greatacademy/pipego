package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// ResponsesConfig configures an OpenAI Responses API (`/v1/responses`) streaming processor.
type ResponsesConfig struct {
	APIKey string
	// Model defaults to "gpt-4o-mini".
	Model string
	// BaseURL defaults to "https://api.openai.com/v1".
	BaseURL string
	// Instructions sets top-level system/developer instructions for the Responses API.
	// If empty, any leading RoleSystem message in llm.Context is extracted automatically.
	Instructions string
	// ReasoningEffort configures reasoning models ("low", "medium", "high").
	ReasoningEffort string
	// ReasoningSummary configures reasoning summaries ("auto", "concise", "detailed").
	ReasoningSummary string
	// MaxOutputTokens caps output token generation when > 0.
	MaxOutputTokens int
	// Temperature optionally overrides sampling temperature.
	Temperature *float64
	// Store controls server-side response persistence (defaults to true when ChainResponses is true).
	Store *bool
	// ChainResponses enables stateful turn chaining via `previous_response_id`, sending only
	// incremental new context items on subsequent turns and automatically falling back to
	// full context replay if the server reports `previous_response_not_found`.
	ChainResponses bool
	// BuiltInTools adds OpenAI built-in Responses tools (e.g. {"type": "web_search_preview"},
	// {"type": "file_search", ...}, {"type": "code_interpreter", ...}).
	BuiltInTools []map[string]any
	// TextFormat sets `text.format` for structured outputs (JSON Schema / json_object).
	TextFormat   map[string]any
	ExtraBody    map[string]any
	ExtraHeaders map[string]string
	HTTPClient   *http.Client
}

// ResponsesLLMService streams completions, reasoning summaries, built-in tools,
// and function calls from the OpenAI Responses API (`POST /v1/responses`).
type ResponsesLLMService struct {
	*pipeline.BaseProcessor
	cfg    ResponsesConfig
	client *http.Client

	chainMu         sync.Mutex
	lastResponseID  string
	chainedMsgCount int
}

// NewResponsesLLMService creates an OpenAI Responses API processor.
func NewResponsesLLMService(cfg ResponsesConfig) *ResponsesLLMService {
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
	s := &ResponsesLLMService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAIResponsesLLMService", s.handleFrame)
	return s
}

// LastResponseID returns the most recent completed Responses API response ID.
func (s *ResponsesLLMService) LastResponseID() string {
	s.chainMu.Lock()
	defer s.chainMu.Unlock()
	return s.lastResponseID
}

// ResetChain clears `previous_response_id` state so the next turn sends the full context.
func (s *ResponsesLLMService) ResetChain() {
	s.chainMu.Lock()
	s.lastResponseID = ""
	s.chainedMsgCount = 0
	s.chainMu.Unlock()
}

func (s *ResponsesLLMService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	cf, ok := frame.(*llm.ContextFrame)
	if !ok {
		return s.PushFrame(ctx, frame, dir)
	}
	s.GoTurn(func(turnCtx context.Context) {
		if err := s.runResponses(turnCtx, cf.Context, true); err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "openai responses completion failed", err, false)
		}
	})
	return nil
}

var errPrevResponseNotFound = errors.New("previous_response_not_found")

func (s *ResponsesLLMService) runResponses(ctx context.Context, lctx *llm.Context, allowRetry bool) error {
	err := s.streamResponsesTurn(ctx, lctx)
	if errors.Is(err, errPrevResponseNotFound) && allowRetry {
		s.ResetChain()
		return s.streamResponsesTurn(ctx, lctx)
	}
	return err
}

func (s *ResponsesLLMService) streamResponsesTurn(ctx context.Context, lctx *llm.Context) error {
	start := time.Now()
	msgs := lctx.Messages()

	instructions := s.cfg.Instructions
	startIdx := 0
	if len(msgs) > 0 && msgs[0].Role == llm.RoleSystem {
		if instructions == "" {
			instructions = msgs[0].Content
		}
		startIdx = 1
	}

	s.chainMu.Lock()
	prevID := ""
	sliceFrom := startIdx
	if s.cfg.ChainResponses && s.lastResponseID != "" && s.chainedMsgCount >= startIdx && s.chainedMsgCount < len(msgs) {
		prevID = s.lastResponseID
		sliceFrom = s.chainedMsgCount
	}
	s.chainMu.Unlock()

	inputItems := buildResponsesInput(msgs[sliceFrom:])

	reqMap := map[string]any{
		"model":  s.cfg.Model,
		"input":  inputItems,
		"stream": true,
	}
	if instructions != "" {
		reqMap["instructions"] = instructions
	}
	if prevID != "" {
		reqMap["previous_response_id"] = prevID
	}
	if s.cfg.Store != nil {
		reqMap["store"] = *s.cfg.Store
	} else if s.cfg.ChainResponses {
		reqMap["store"] = true
	}
	if s.cfg.MaxOutputTokens > 0 {
		reqMap["max_output_tokens"] = s.cfg.MaxOutputTokens
	}
	if s.cfg.Temperature != nil {
		reqMap["temperature"] = *s.cfg.Temperature
	}
	if s.cfg.ReasoningEffort != "" || s.cfg.ReasoningSummary != "" {
		reasoning := map[string]any{}
		if s.cfg.ReasoningEffort != "" {
			reasoning["effort"] = s.cfg.ReasoningEffort
		}
		if s.cfg.ReasoningSummary != "" {
			reasoning["summary"] = s.cfg.ReasoningSummary
		}
		reqMap["reasoning"] = reasoning
	}
	if s.cfg.TextFormat != nil {
		reqMap["text"] = map[string]any{"format": s.cfg.TextFormat}
	}

	var tools []any
	for _, bt := range s.cfg.BuiltInTools {
		tools = append(tools, bt)
	}
	for _, ts := range lctx.ToolSchemas() {
		tools = append(tools, map[string]any{
			"type":        "function",
			"name":        ts.Name,
			"description": ts.Description,
			"parameters":  ts.Parameters,
		})
	}
	if len(tools) > 0 {
		reqMap["tools"] = tools
	}
	for k, v := range s.cfg.ExtraBody {
		reqMap[k] = v
	}

	body, err := json.Marshal(reqMap)
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/responses"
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
		return fmt.Errorf("openai responses request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		rawErr := strings.TrimSpace(string(errBody))
		if prevID != "" && strings.Contains(rawErr, "previous_response_not_found") {
			return errPrevResponseNotFound
		}
		return fmt.Errorf("openai responses status %d: %s", resp.StatusCode, rawErr)
	}

	if err := s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream); err != nil {
		return err
	}
	defer func() {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	}()

	type respFuncCall struct {
		callID string
		name   string
		args   strings.Builder
	}
	callsByItemID := map[string]*respFuncCall{}
	callOrder := make([]string, 0)
	gotFirstToken := false
	var completedResponseID string

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			continue
		}

		var ev map[string]any
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			continue
		}
		evType, _ := ev["type"].(string)

		switch evType {
		case "response.created":
			if rObj, ok := ev["response"].(map[string]any); ok {
				if id, ok := rObj["id"].(string); ok && id != "" {
					completedResponseID = id
				}
			}
		case "response.output_text.delta":
			delta, _ := ev["delta"].(string)
			if delta == "" {
				continue
			}
			if !gotFirstToken {
				gotFirstToken = true
				_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
					Kind:      frames.MetricsKindTTFB,
					Processor: s.Name(),
					Model:     s.cfg.Model,
					Value:     time.Since(start).Seconds(),
				}), pipeline.Downstream)
			}
			if err := s.PushFrame(ctx, frames.NewLLMTextFrame(delta), pipeline.Downstream); err != nil {
				return err
			}
		case "response.reasoning_summary_text.delta":
			if delta, _ := ev["delta"].(string); delta != "" {
				if err := s.PushFrame(ctx, frames.NewLLMThoughtFrame(delta), pipeline.Downstream); err != nil {
					return err
				}
			}
		case "response.output_item.added":
			item, _ := ev["item"].(map[string]any)
			if item == nil || item["type"] != "function_call" {
				continue
			}
			itemID, _ := item["id"].(string)
			callID, _ := item["call_id"].(string)
			name, _ := item["name"].(string)
			if itemID == "" {
				itemID = callID
			}
			if _, exists := callsByItemID[itemID]; !exists {
				callsByItemID[itemID] = &respFuncCall{callID: callID, name: name}
				callOrder = append(callOrder, itemID)
			}
		case "response.function_call_arguments.delta":
			itemID, _ := ev["item_id"].(string)
			delta, _ := ev["delta"].(string)
			if fc, ok := callsByItemID[itemID]; ok {
				fc.args.WriteString(delta)
			}
		case "response.function_call_arguments.done":
			itemID, _ := ev["item_id"].(string)
			fullArgs, _ := ev["arguments"].(string)
			if fc, ok := callsByItemID[itemID]; ok && fullArgs != "" {
				fc.args.Reset()
				fc.args.WriteString(fullArgs)
			}
		case "response.completed":
			if rObj, ok := ev["response"].(map[string]any); ok {
				if id, ok := rObj["id"].(string); ok && id != "" {
					completedResponseID = id
				}
				if usage, ok := rObj["usage"].(map[string]any); ok {
					inTok, _ := usage["input_tokens"].(float64)
					outTok, _ := usage["output_tokens"].(float64)
					if inTok > 0 || outTok > 0 {
						_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
							Kind:      frames.MetricsKindLLMUsage,
							Processor: s.Name(),
							Model:     s.cfg.Model,
							PromptTok: int(inTok),
							ComplTok:  int(outTok),
						}), pipeline.Downstream)
					}
				}
			}
		case "response.failed", "response.incomplete":
			if rObj, ok := ev["response"].(map[string]any); ok {
				if errObj, ok := rObj["error"].(map[string]any); ok {
					if code, _ := errObj["code"].(string); code == "previous_response_not_found" && prevID != "" {
						return errPrevResponseNotFound
					}
					if msg, _ := errObj["message"].(string); msg != "" {
						return errors.New(msg)
					}
				}
				if inc, ok := rObj["incomplete_details"].(map[string]any); ok {
					if reason, _ := inc["reason"].(string); reason != "" {
						return fmt.Errorf("response incomplete: %s", reason)
					}
				}
			}
			return fmt.Errorf("openai responses event %s", evType)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	if s.cfg.ChainResponses && completedResponseID != "" {
		s.chainMu.Lock()
		s.lastResponseID = completedResponseID
		s.chainedMsgCount = len(msgs)
		s.chainMu.Unlock()
	}

	for _, itemID := range callOrder {
		fc := callsByItemID[itemID]
		var parsed map[string]any
		if raw := strings.TrimSpace(fc.args.String()); raw != "" {
			_ = json.Unmarshal([]byte(raw), &parsed)
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(fc.name, fc.callID, parsed), pipeline.Downstream)
		res, callErr := lctx.InvokeToolCancellable(ctx, fc.callID, fc.name, parsed)
		if callErr != nil {
			res = map[string]string{"error": callErr.Error()}
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(fc.name, fc.callID, parsed, res, true), pipeline.Downstream)
	}

	return nil
}

func buildResponsesInput(msgs []llm.Message) []map[string]any {
	items := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		switch m.Role {
		case llm.RoleTool:
			items = append(items, map[string]any{
				"type":    "function_call_output",
				"call_id": m.ToolCallID,
				"output":  m.Content,
			})
		case llm.RoleAssistant:
			if m.Content != "" {
				items = append(items, map[string]any{
					"type": "message",
					"role": "assistant",
					"content": []map[string]any{
						{"type": "output_text", "text": m.Content},
					},
				})
			}
			for _, tc := range m.ToolCalls {
				argsRaw, _ := json.Marshal(tc.Arguments)
				items = append(items, map[string]any{
					"type":      "function_call",
					"call_id":   tc.ID,
					"name":      tc.Name,
					"arguments": string(argsRaw),
				})
			}
		case llm.RoleUser, llm.RoleSystem:
			role := string(m.Role)
			if m.Role == llm.RoleSystem {
				role = "developer"
			}
			if len(m.Parts) > 0 {
				parts := make([]map[string]any, 0, len(m.Parts))
				for _, p := range m.Parts {
					switch p.Type {
					case "text":
						parts = append(parts, map[string]any{"type": "input_text", "text": p.Text})
					case "image_url":
						parts = append(parts, map[string]any{"type": "input_image", "image_url": p.URL})
					case "image_base64":
						mime := p.MIMEType
						if mime == "" {
							mime = "image/jpeg"
						}
						parts = append(parts, map[string]any{
							"type":      "input_image",
							"image_url": "data:" + mime + ";base64," + p.Data,
						})
					}
				}
				items = append(items, map[string]any{
					"type":    "message",
					"role":    role,
					"content": parts,
				})
			} else {
				items = append(items, map[string]any{
					"type": "message",
					"role": role,
					"content": []map[string]any{
						{"type": "input_text", "text": m.Content},
					},
				})
			}
		}
	}
	return items
}
