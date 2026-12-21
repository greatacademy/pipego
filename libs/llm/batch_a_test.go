package llm_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// source: tests/test_llm_reasoning_token_usage.py, tests/test_llm_token_usage_totals.py
func TestTokenUsageTrackerAndCancellableTools(t *testing.T) {
	tracker := llm.NewTokenUsageTracker()
	tracker.Record("claude-sonnet-4", llm.TokenUsage{PromptTokens: 100, CompletionTokens: 50, ReasoningTokens: 20, CachedTokens: 40})
	tracker.Record("claude-sonnet-4", llm.TokenUsage{PromptTokens: 80, CompletionTokens: 30})
	tot := tracker.Totals()
	if tot.PromptTokens != 180 || tot.CompletionTokens != 80 || tot.ReasoningTokens != 20 || tot.CachedTokens != 40 || tot.TotalTokens != 280 {
		t.Fatalf("unexpected totals: %+v", tot)
	}

	// source: tests/test_function_call_cancel_pipeline.py
	lctx := llm.NewContext()
	started := make(chan struct{})
	cancelled := make(chan struct{})
	lctx.RegisterTool(llm.Tool{
		Schema:            llm.ToolSchema{Name: "slow_tool"},
		CancelOnInterrupt: true,
		Handler: func(ctx context.Context, _ map[string]any) (any, error) {
			close(started)
			<-ctx.Done()
			close(cancelled)
			return nil, ctx.Err()
		},
	})
	go func() {
		_, _ = lctx.InvokeToolCancellable(t.Context(), "call-1", "slow_tool", nil)
	}()
	<-started
	if n := lctx.CancelInFlightTools(); n != 1 {
		t.Fatalf("cancelled = %d, want 1", n)
	}
	<-cancelled
}

// source: tests/test_expression_formatter.py, tests/test_tts_expression.py
func TestExpressionAdapterFormatting(t *testing.T) {
	cart := llm.NewCartesiaExpressionAdapter()
	if got := cart.Format("Hello <laugh> world <unknown>"); got != "Hello [laughter] world" {
		t.Fatalf("cartesia format = %q", got)
	}
	el := llm.NewElevenLabsExpressionAdapter()
	if got := el.Format("<whisper> Secret <dramatically> now"); got != "[whispers] Secret [dramatically] now" {
		t.Fatalf("elevenlabs format = %q", got)
	}
	base := llm.NewBaseExpressionAdapter()
	if got := base.Format("Plain <laugh> text"); got != "Plain text" {
		t.Fatalf("base format = %q", got)
	}
}

// source: tests/test_mcp_service.py
func TestMCPClientDiscoverAndInvoke(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     uint64         `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{{
						"name":        "lookup_user",
						"description": "Look up a user",
						"inputSchema": map[string]any{"type": "object"},
					}},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"user": "Ada"},
			})
		}
	}))
	defer srv.Close()

	client := llm.NewMCPClient(llm.MCPConfig{Endpoint: srv.URL})
	lctx := llm.NewContext()
	schemas, err := client.RegisterTools(t.Context(), lctx)
	if err != nil {
		t.Fatalf("RegisterTools: %v", err)
	}
	if len(schemas) != 1 || schemas[0].Name != "lookup_user" {
		t.Fatalf("unexpected schemas: %+v", schemas)
	}
	res, err := lctx.InvokeTool(t.Context(), "lookup_user", map[string]any{"id": 1})
	if err != nil {
		t.Fatalf("InvokeTool: %v", err)
	}
	m, ok := res.(map[string]any)
	if !ok || m["user"] != "Ada" {
		t.Fatalf("unexpected MCP result: %#v", res)
	}
}

// source: tests/test_wait_reassurance_llm_extension.py, tests/test_ivr_navigation.py
func TestWaitReassuranceAndIVRNavigator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reassure := llm.NewWaitReassuranceProcessor(50*time.Millisecond, "Still checking...")
		ivr := llm.NewIVRNavigator(llm.IVRRule{PromptContains: "press 2 for billing", Digit: "2"})

		gotSpeak := make(chan string, 1)
		gotDTMF := make(chan string, 1)
		tap := pipeline.FuncProcessor("Tap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				switch v := f.(type) {
				case *frames.TTSSpeakFrame:
					gotSpeak <- v.Text
				case *frames.DTMFOutputFrame:
					gotDTMF <- v.Digit
				}
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(reassure, ivr, tap)
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = p.Stop(context.Background()) }()

		_ = p.QueueFrame(t.Context(), frames.NewFunctionCallInProgressFrame("slow", "c1", nil), pipeline.Downstream)
		_ = p.QueueFrame(t.Context(), frames.NewTranscriptionFrame("Please press 2 for billing.", "ivr", "en"), pipeline.Downstream)
		time.Sleep(80 * time.Millisecond)
		synctest.Wait()

		if msg := <-gotSpeak; msg != "Still checking..." {
			t.Fatalf("reassurance = %q", msg)
		}
		if d := <-gotDTMF; d != "2" {
			t.Fatalf("dtmf = %q, want 2", d)
		}
	})
}
