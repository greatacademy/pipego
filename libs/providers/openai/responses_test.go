package openai_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/openai"
)

func TestOpenAIResponsesStreamingChainingAndTools(t *testing.T) {
	var mu sync.Mutex
	var seenReqs []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			http.NotFound(w, r)
			return
		}
		var reqBody map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		mu.Lock()
		seenReqs = append(seenReqs, reqBody)
		turn := len(seenReqs)
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		send := func(ev string) {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", ev)
			if flusher != nil {
				flusher.Flush()
			}
		}

		if turn == 1 {
			send(`{"type":"response.created","response":{"id":"resp_001"}}`)
			send(`{"type":"response.reasoning_summary_text.delta","delta":"Checking tool..."}`)
			send(`{"type":"response.output_text.delta","delta":"Hello "}`)
			send(`{"type":"response.output_text.delta","delta":"world!"}`)
			send(`{"type":"response.output_item.added","item":{"id":"fc_1","type":"function_call","call_id":"call_42","name":"get_time"}}`)
			send(`{"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{\"tz\":"}`)
			send(`{"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"\"UTC\"}"}`)
			send(`{"type":"response.completed","response":{"id":"resp_001","usage":{"input_tokens":15,"output_tokens":7}}}`)
			return
		}
		// Turn 2: verify previous_response_id was sent.
		send(`{"type":"response.created","response":{"id":"resp_002"}}`)
		send(`{"type":"response.output_text.delta","delta":"Follow-up ok"}`)
		send(`{"type":"response.completed","response":{"id":"resp_002","usage":{"input_tokens":5,"output_tokens":3}}}`)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	svc := openai.NewResponsesLLMService(openai.ResponsesConfig{
		APIKey:           "test-key",
		Model:            "gpt-5-mini",
		BaseURL:          srv.URL,
		ReasoningEffort:  "low",
		ReasoningSummary: "concise",
		ChainResponses:   true,
		BuiltInTools:     []map[string]any{{"type": "web_search_preview"}},
	})

	h, err := pipeline.NewHarness(ctx, svc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	lctx := llm.NewContext(
		llm.Message{Role: llm.RoleSystem, Content: "Be brief."},
		llm.Message{Role: llm.RoleUser, Content: "What time is it?"},
	)
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{Name: "get_time", Description: "Get current time"},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"tz": args["tz"], "time": "12:00"}, nil
		},
	})

	_ = h.Push(ctx, llm.NewContextFrame(lctx))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && svc.LastResponseID() != "resp_001" {
		time.Sleep(15 * time.Millisecond)
	}
	if svc.LastResponseID() != "resp_001" {
		t.Fatalf("expected LastResponseID resp_001, got %q", svc.LastResponseID())
	}

	var gotText, gotThought strings.Builder
	var gotToolRes, gotUsage bool
	for _, f := range h.Downstream() {
		switch v := f.(type) {
		case *frames.LLMTextFrame:
			gotText.WriteString(v.Text)
		case *frames.LLMThoughtFrame:
			gotThought.WriteString(v.Text)
		case *frames.FunctionCallResultFrame:
			if v.FunctionName == "get_time" && v.ToolCallID == "call_42" {
				gotToolRes = true
			}
		case *frames.MetricsFrame:
			for _, md := range v.Data {
				if md.Kind == frames.MetricsKindLLMUsage && md.PromptTok == 15 {
					gotUsage = true
				}
			}
		}
	}
	if gotText.String() != "Hello world!" || gotThought.String() != "Checking tool..." || !gotToolRes || !gotUsage {
		t.Fatalf("turn 1 mismatch: text=%q thought=%q tool=%v usage=%v", gotText.String(), gotThought.String(), gotToolRes, gotUsage)
	}

	// Turn 2: append one new user message and verify `previous_response_id` chaining sends only the new item.
	lctx.AddMessage(llm.Message{Role: llm.RoleUser, Content: "Thanks!"})
	_ = h.Push(ctx, llm.NewContextFrame(lctx))

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && svc.LastResponseID() != "resp_002" {
		time.Sleep(15 * time.Millisecond)
	}
	if svc.LastResponseID() != "resp_002" {
		t.Fatalf("expected LastResponseID resp_002, got %q", svc.LastResponseID())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenReqs) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(seenReqs))
	}
	if seenReqs[0]["instructions"] != "Be brief." {
		t.Fatalf("expected instructions extracted from system prompt, got %v", seenReqs[0]["instructions"])
	}
	if seenReqs[1]["previous_response_id"] != "resp_001" {
		t.Fatalf("expected previous_response_id=resp_001 on turn 2, got %v", seenReqs[1]["previous_response_id"])
	}
	if inp, ok := seenReqs[1]["input"].([]any); !ok || len(inp) != 1 {
		t.Fatalf("expected incremental input len=1 on chained turn 2, got %v", seenReqs[1]["input"])
	}
}
