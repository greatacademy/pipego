package durable_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Pi-in-Go/PiG/ai"
	pigdurable "github.com/Pi-in-Go/PiG/durable"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/harness"
	pigdur "github.com/greatacademy/pipego/harness/pig/durable"
	"github.com/greatacademy/pipego/pipeline"
)

func fauxModels(steps ...ai.FauxResponseStep) *ai.Models {
	faux := ai.NewFauxProvider(ai.FauxConfig{})
	models := ai.CreateModels()
	models.SetProvider(faux.Provider())
	faux.SetResponses(steps)
	return models
}

func fauxTextStep(text string) ai.FauxResponseStep {
	return ai.FauxStaticStep(ai.FauxResponse{
		Content: []ai.FauxContentBlock{ai.FauxText(text)},
	})
}

func fauxToolStep(name string, args map[string]any, callID string) ai.FauxResponseStep {
	return ai.FauxStaticStep(ai.FauxResponse{
		Content:    []ai.FauxContentBlock{ai.FauxToolCall(name, args, &ai.FauxToolCallOptions{ID: callID})},
		StopReason: "toolUse",
	})
}

func TestDurableSQLiteModeAStreamingAndRTVIBridge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, chunk := range []string{
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello from "},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"durable PiG!"},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			"data: [DONE]\n\n",
		} {
			_, _ = io.WriteString(w, chunk)
		}
	}))
	defer srv.Close()

	tmp := t.TempDir()
	agentDir := filepath.Join(tmp, "agent")
	if err := os.MkdirAll(agentDir, 0o700); err != nil {
		t.Fatalf("mkdir agentDir: %v", err)
	}
	modelsJSON := fmt.Sprintf(`{
  "providers": {
    "localmock": {
      "baseUrl": %q,
      "apiKey": "test-key",
      "api": "openai-completions",
      "models": [{"id": "mock-1", "name": "Mock 1", "contextWindow": 32000, "maxTokens": 1024, "input": ["text"]}]
    }
  }
}`, srv.URL)
	if err := os.WriteFile(filepath.Join(agentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatalf("write models.json: %v", err)
	}

	dbPath := filepath.Join(tmp, "durable", "state.db")
	backend := pigdur.NewBackend(pigdur.Config{
		StorageKind:               pigdur.StorageSQLite,
		StoragePath:               dbPath,
		AgentDir:                  agentDir,
		DisableBuiltinCodingTools: true,
	})
	defer func() { _ = backend.Close() }()

	sess, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:      tmp,
		Provider:     "localmock",
		Model:        "mock-1",
		SystemPrompt: "Be concise.",
	})
	if err != nil {
		t.Fatalf("durable.Backend.Open: %v", err)
	}
	defer func() { _ = sess.Close() }()

	proc := harness.NewProcessor(sess, harness.ProcessorConfig{
		InterruptPolicy: harness.InterruptSteer,
	})
	h, err := pipeline.NewHarness(t.Context(), proc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	if err := h.Push(t.Context(), frames.NewTranscriptionFrame("say hello", "user-1", "")); err != nil {
		t.Fatalf("Push TranscriptionFrame: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	var gotText string
	var gotEnd bool
	for time.Now().Before(deadline) {
		gotText = ""
		gotEnd = false
		for _, f := range h.Downstream() {
			switch v := f.(type) {
			case *frames.LLMTextFrame:
				gotText += v.Text
			case *frames.LLMFullResponseEndFrame:
				gotEnd = true
			}
		}
		if gotEnd && gotText != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !gotEnd || gotText != "Hello from durable PiG!" {
		t.Fatalf("unexpected durable Mode A output: end=%v text=%q", gotEnd, gotText)
	}

	st, err := sess.State(t.Context())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if st.Provider != "localmock" || st.ModelID != "mock-1" || !strings.HasPrefix(st.SessionID, "conv:") {
		t.Fatalf("unexpected durable session state: %+v", st)
	}

	// Verify Fork creates a new durable conversation and ListConversations sees both.
	forkRef, err := sess.Fork(t.Context(), "")
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if forkRef == "" || forkRef == st.SessionID {
		t.Fatalf("expected distinct forked conversation ref, got %q (orig %q)", forkRef, st.SessionID)
	}

	bridge := harness.NewRTVIBridge(sess, harness.WithSessionLister(backend.ListConversations))
	listed, err := bridge.HandleClientMessage(t.Context(), harness.CmdAgentSessionList, nil)
	if err != nil {
		t.Fatalf("session.list: %v", err)
	}
	m, _ := listed.(map[string]any)
	summaries, _ := m["sessions"].([]harness.SessionSummary)
	if len(summaries) < 2 {
		t.Fatalf("expected at least 2 durable conversations after fork, got %+v", summaries)
	}
}

func TestDurableCrashRecoveryParkedApprovalAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "durable", "recovery.db")

	var ranCount atomic.Int32
	newBashTool := func() *pigdurable.ToolRegistration {
		return &pigdurable.ToolRegistration{
			Name:        "bash",
			Description: "Run a shell command",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"command": map[string]any{"type": "string"}},
				"required":   []any{"command"},
			},
			Execute: func(_ context.Context, args any, _ pigdurable.ToolExecutionApi) (pigdurable.ToolExecutionResult, error) {
				ranCount.Add(1)
				cmd, _ := args.(map[string]any)["command"].(string)
				return pigdurable.ToolExecutionResult{
					Output: []ai.ToolResultMessageContent{ai.TextContent{Text: "executed: " + cmd}},
				}, nil
			},
		}
	}

	// Phase 1: Start first Backend, trigger risky bash call, observe parked approval.
	backend1 := pigdur.NewBackend(pigdur.Config{
		StorageKind:               pigdur.StorageSQLite,
		StoragePath:               dbPath,
		Models:                    fauxModels(fauxToolStep("bash", map[string]any{"command": "rm -rf build"}, "call-1")),
		DisableBuiltinCodingTools: true,
		ExtraTools:                []*pigdurable.ToolRegistration{newBashTool()},
		ApprovalPolicy:            pigdur.ApprovalRisky,
	})

	sess1, err := backend1.Open(t.Context(), harness.SessionOptions{
		Provider: "faux",
		Model:    "faux-1",
	})
	if err != nil {
		t.Fatalf("backend1.Open: %v", err)
	}
	st1, err := sess1.State(t.Context())
	if err != nil {
		t.Fatalf("sess1.State: %v", err)
	}
	convRef := st1.SessionID

	if err := sess1.Prompt(t.Context(), "clean build", nil); err != nil {
		t.Fatalf("sess1.Prompt: %v", err)
	}

	// Wait until BeforeTool parks the task and emits EventUIRequest.
	var uiReqID string
	deadline := time.After(5 * time.Second)
	for uiReqID == "" {
		select {
		case ev := <-sess1.Events():
			if ev.Type == harness.EventUIRequest && ev.UIRequest != nil && ev.UIRequest.Method == "confirm" {
				uiReqID = ev.UIRequest.ID
			}
		case <-deadline:
			t.Fatalf("timed out waiting for EventUIRequest on risky bash call")
		}
	}

	// Wait until the sleeping task is committed in SQLite.
	var pending1 []pigdur.PendingApproval
	pollDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(pollDeadline) {
		pending1, err = backend1.ListPendingApprovals(t.Context())
		if err == nil && len(pending1) == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(pending1) != 1 || pending1[0].ID != uiReqID || pending1[0].ToolName != "bash" {
		t.Fatalf("unexpected pending approvals before restart: %+v (want id=%q)", pending1, uiReqID)
	}
	if ranCount.Load() != 0 {
		t.Fatalf("bash tool must not execute before approval")
	}

	// Phase 2: Simulate full process restart by closing session and backend completely!
	if err := sess1.Close(); err != nil {
		t.Fatalf("sess1.Close: %v", err)
	}
	if err := backend1.Close(); err != nil {
		t.Fatalf("backend1.Close: %v", err)
	}

	// Phase 3: Reopen brand-new Backend against the exact same SQLite DB.
	backend2 := pigdur.NewBackend(pigdur.Config{
		StorageKind:               pigdur.StorageSQLite,
		StoragePath:               dbPath,
		Models:                    fauxModels(fauxTextStep("Cleaned after restart!")),
		DisableBuiltinCodingTools: true,
		ExtraTools:                []*pigdurable.ToolRegistration{newBashTool()},
		ApprovalPolicy:            pigdur.ApprovalRisky,
	})
	defer func() { _ = backend2.Close() }()

	pending2, err := backend2.ListPendingApprovals(t.Context())
	if err != nil {
		t.Fatalf("backend2.ListPendingApprovals: %v", err)
	}
	if len(pending2) != 1 || pending2[0].ID != uiReqID || pending2[0].ToolName != "bash" {
		raw2, _ := backend2.RawHarness(t.Context())
		ins2, _ := raw2.Inspect(t.Context())
		t.Fatalf("expected parked approval to survive restart, got %+v (inspect=%+v)", pending2, ins2)
	}

	// Reattach a new session to the resumed durable conversation and verify it
	// immediately re-surfaces the parked EventUIRequest.
	sess2, err := backend2.Open(t.Context(), harness.SessionOptions{
		ResumePath: convRef,
	})
	if err != nil {
		t.Fatalf("backend2.Open(ResumePath=%q): %v", convRef, err)
	}
	defer func() { _ = sess2.Close() }()

	select {
	case ev := <-sess2.Events():
		if ev.Type != harness.EventUIRequest || ev.UIRequest == nil || ev.UIRequest.ID != uiReqID {
			t.Fatalf("expected re-emitted EventUIRequest %q on resume, got %+v", uiReqID, ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for re-emitted EventUIRequest on resumed session")
	}

	// Approve via RespondUI -> wakes the parked task, executes bash, streams final answer!
	approved := true
	if err := sess2.RespondUI(t.Context(), harness.UIResponse{
		ID:        uiReqID,
		Confirmed: &approved,
	}); err != nil {
		t.Fatalf("sess2.RespondUI: %v", err)
	}

	var reply strings.Builder
	var settled bool
	wakeDeadline := time.After(5 * time.Second)
	for !settled {
		select {
		case ev, ok := <-sess2.Events():
			if !ok {
				t.Fatalf("sess2 events closed before settling")
			}
			if ev.Type == harness.EventTextDelta {
				reply.WriteString(ev.Text)
			}
			if ev.Type == harness.EventAgentSettled {
				settled = true
			}
		case <-wakeDeadline:
			t.Fatalf("timed out waiting for resumed durable turn to settle (partial reply=%q)", reply.String())
		}
	}
	if ranCount.Load() != 1 {
		t.Fatalf("expected bash tool to execute once after approval, got %d", ranCount.Load())
	}
	if reply.String() != "Cleaned after restart!" {
		t.Fatalf("resumed reply = %q, want %q", reply.String(), "Cleaned after restart!")
	}

	// Pending approvals list is now empty.
	remaining, err := backend2.ListPendingApprovals(t.Context())
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 pending approvals after resolution, got %+v (err=%v)", remaining, err)
	}
}

func TestDurableJSONLAndMemoryStorageBackends(t *testing.T) {
	cases := []struct {
		name string
		kind pigdur.StorageKind
		path string
	}{
		{name: "memory", kind: pigdur.StorageMemory},
		{name: "jsonl", kind: pigdur.StorageJSONL, path: filepath.Join(t.TempDir(), "jsonl-store")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := pigdur.NewBackend(pigdur.Config{
				StorageKind:               tc.kind,
				StoragePath:               tc.path,
				Models:                    fauxModels(fauxTextStep("ok-" + tc.name)),
				DisableBuiltinCodingTools: true,
			})
			defer func() { _ = b.Close() }()

			s, err := b.Open(t.Context(), harness.SessionOptions{
				Provider: "faux",
				Model:    "faux-1",
			})
			if err != nil {
				t.Fatalf("Open(%s): %v", tc.name, err)
			}
			defer func() { _ = s.Close() }()

			if err := s.Prompt(t.Context(), "ping", nil); err != nil {
				t.Fatalf("Prompt(%s): %v", tc.name, err)
			}

			var text strings.Builder
			var settled bool
			deadline := time.After(5 * time.Second)
			for !settled {
				select {
				case ev := <-s.Events():
					if ev.Type == harness.EventTextDelta {
						text.WriteString(ev.Text)
					}
					if ev.Type == harness.EventAgentSettled {
						settled = true
					}
				case <-deadline:
					t.Fatalf("timed out waiting for %s turn to settle", tc.name)
				}
			}
			if text.String() != "ok-"+tc.name {
				t.Fatalf("%s reply = %q, want %q", tc.name, text.String(), "ok-"+tc.name)
			}
		})
	}
}
