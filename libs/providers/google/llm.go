package google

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

const defaultBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// Config configures a Google Gemini streaming LLM processor.
type Config struct {
	APIKey     string
	Model      string
	BaseURL    string
	HTTPClient *http.Client
}

// LLMService streams Gemini generateContent SSE responses.
type LLMService struct {
	*pipeline.BaseProcessor
	cfg    Config
	client *http.Client
}

// NewLLMService creates a Google Gemini LLMService processor.
func NewLLMService(cfg Config) *LLMService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "gemini-2.5-flash"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	s := &LLMService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("GoogleLLMService", s.handleFrame)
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
		if err := s.runGenerate(turnCtx, cf.Context); err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "google gemini generation failed", err, false)
		}
	})
	return nil
}

func (s *LLMService) runGenerate(ctx context.Context, lctx *llm.Context) error {
	start := time.Now()
	var sysParts []map[string]any
	var contents []map[string]any
	for _, m := range lctx.Messages() {
		switch m.Role {
		case llm.RoleSystem:
			sysParts = append(sysParts, map[string]any{"text": m.Content})
		case llm.RoleUser:
			if len(m.Parts) > 0 {
				parts := make([]map[string]any, 0, len(m.Parts))
				for _, p := range m.Parts {
					switch p.Type {
					case "text":
						parts = append(parts, map[string]any{"text": p.Text})
					case "image_base64":
						mime := p.MIMEType
						if mime == "" {
							mime = "image/jpeg"
						}
						parts = append(parts, map[string]any{
							"inlineData": map[string]string{"mimeType": mime, "data": p.Data},
						})
					}
				}
				contents = append(contents, map[string]any{"role": "user", "parts": parts})
			} else {
				contents = append(contents, map[string]any{
					"role":  "user",
					"parts": []map[string]any{{"text": m.Content}},
				})
			}
		case llm.RoleAssistant:
			contents = append(contents, map[string]any{
				"role":  "model",
				"parts": []map[string]any{{"text": m.Content}},
			})
		case llm.RoleTool:
			contents = append(contents, map[string]any{
				"role":  "user",
				"parts": []map[string]any{{"text": m.Content}},
			})
		}
	}

	reqBody := map[string]any{"contents": contents}
	if len(sysParts) > 0 {
		reqBody["systemInstruction"] = map[string]any{"parts": sysParts}
	}
	if schemas := lctx.ToolSchemas(); len(schemas) > 0 {
		decls := make([]map[string]any, 0, len(schemas))
		for _, ts := range schemas {
			decl := map[string]any{
				"name":        ts.Name,
				"description": ts.Description,
			}
			if ts.Parameters != nil {
				decl["parameters"] = ts.Parameters
			}
			decls = append(decls, decl)
		}
		reqBody["tools"] = []map[string]any{{"functionDeclarations": decls}}
	}

	raw, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	endpoint := fmt.Sprintf("%s/models/%s:streamGenerateContent?alt=sse&key=%s",
		strings.TrimRight(s.cfg.BaseURL, "/"), s.cfg.Model, s.cfg.APIKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("gemini request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("gemini status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
	defer func() {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	}()

	type geminiFuncCall struct {
		Name string         `json:"name"`
		Args map[string]any `json:"args"`
	}
	var pendingCalls []geminiFuncCall

	gotFirst := false
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		var chunk struct {
			Candidates []struct {
				Content struct {
					Parts []struct {
						Text         string          `json:"text"`
						Thought      bool            `json:"thought"`
						FunctionCall *geminiFuncCall `json:"functionCall"`
					} `json:"parts"`
				} `json:"content"`
			} `json:"candidates"`
			UsageMetadata *struct {
				PromptTokenCount     int `json:"promptTokenCount"`
				CandidatesTokenCount int `json:"candidatesTokenCount"`
			} `json:"usageMetadata"`
		}
		if json.Unmarshal([]byte(data), &chunk) != nil {
			continue
		}
		if chunk.UsageMetadata != nil && (chunk.UsageMetadata.PromptTokenCount > 0 || chunk.UsageMetadata.CandidatesTokenCount > 0) {
			_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
				Kind:      frames.MetricsKindLLMUsage,
				Processor: s.Name(),
				Model:     s.cfg.Model,
				PromptTok: chunk.UsageMetadata.PromptTokenCount,
				ComplTok:  chunk.UsageMetadata.CandidatesTokenCount,
			}), pipeline.Downstream)
		}
		for _, cand := range chunk.Candidates {
			for _, part := range cand.Content.Parts {
				if part.FunctionCall != nil && part.FunctionCall.Name != "" {
					pendingCalls = append(pendingCalls, *part.FunctionCall)
				}
				if part.Text == "" {
					continue
				}
				if part.Thought {
					if err := s.PushFrame(ctx, frames.NewLLMThoughtFrame(part.Text), pipeline.Downstream); err != nil {
						return err
					}
					continue
				}
				if !gotFirst {
					gotFirst = true
					_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
						Kind:      frames.MetricsKindTTFB,
						Processor: s.Name(),
						Model:     s.cfg.Model,
						Value:     time.Since(start).Seconds(),
					}), pipeline.Downstream)
				}
				if err := s.PushFrame(ctx, frames.NewLLMTextFrame(part.Text), pipeline.Downstream); err != nil {
					return err
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	for i, fc := range pendingCalls {
		callID := fmt.Sprintf("gemini_call_%d", i+1)
		_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(fc.Name, callID, fc.Args), pipeline.Downstream)
		res, callErr := lctx.InvokeTool(ctx, fc.Name, fc.Args)
		if callErr != nil {
			res = map[string]string{"error": callErr.Error()}
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(fc.Name, callID, fc.Args, res, true), pipeline.Downstream)
	}
	return nil
}
