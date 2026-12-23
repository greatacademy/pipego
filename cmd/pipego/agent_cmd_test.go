package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Pi-in-Go/PiG/ai"
	pigcli "github.com/Pi-in-Go/PiG/coding/cli"
	pigdurable "github.com/Pi-in-Go/PiG/durable"

	"github.com/greatacademy/pipego/eval"
	"github.com/greatacademy/pipego/harness"
	pigdur "github.com/greatacademy/pipego/harness/pig/durable"
)

func TestAgentListSessionsAuthAndPiGPassthrough(t *testing.T) {
	homeRoot := filepath.Join(t.TempDir(), "agent-home")
	agentDir := filepath.Join(homeRoot, "agent")
	sessSub := filepath.Join(agentDir, "sessions", "proj-demo")
	if err := os.MkdirAll(sessSub, 0o700); err != nil {
		t.Fatalf("mkdir sessions: %v", err)
	}
	sessFile := filepath.Join(sessSub, "s1.jsonl")
	sessBody := strings.Join([]string{
		`{"type":"session","id":"sess-42","cwd":"/work/app","timestamp":"2026-12-22T12:00:00Z"}`,
		`{"type":"session_info","name":"Voice Debug"}`,
		`{"type":"message","message":{"role":"user","content":"hi"}}`,
		`{"type":"message","message":{"role":"assistant","content":"hello"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(sessFile, []byte(sessBody), 0o600); err != nil {
		t.Fatalf("write session jsonl: %v", err)
	}

	// 1. `pipego list harness --json` lists pig-embed and pig-rpc.
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"list", "harness", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("list harness: %v", err)
	}
	if !strings.Contains(out.String(), `"pig-embed"`) || !strings.Contains(out.String(), `"pig-durable"`) || !strings.Contains(out.String(), `"pig-rpc"`) {
		t.Fatalf("unexpected list harness output: %s", out.String())
	}

	// 2. `pipego --home <homeRoot> agent sessions --json` reads isolated $PIPEGO_HOME/agent/sessions.
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "sessions", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent sessions: %v", err)
	}
	if !strings.Contains(out.String(), `"sess-42"`) || !strings.Contains(out.String(), `"Voice Debug"`) {
		t.Fatalf("unexpected agent sessions output: %s", out.String())
	}

	// 3. `pipego --home <homeRoot> agent auth --json` reports agent_dir cleanly.
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "auth", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent auth: %v", err)
	}
	var authResp struct {
		AgentDir string `json:"agent_dir"`
	}
	if err := json.Unmarshal(out.Bytes(), &authResp); err != nil {
		t.Fatalf("unmarshal agent auth: %v\nraw: %s", err, out.String())
	}
	if authResp.AgentDir != agentDir {
		t.Fatalf("agent_dir = %q, want %q", authResp.AgentDir, agentDir)
	}

	// 4. `pipego --home <homeRoot> agent pig models --json` injects --agent-dir & PIG_HOME.
	origRunner := runPiGCLIMain
	t.Cleanup(func() { runPiGCLIMain = origRunner })

	var capturedArgs []string
	var capturedPiGHome string
	runPiGCLIMain = func(args []string, _ *pigcli.MainOptions) {
		capturedArgs = append([]string(nil), args...)
		capturedPiGHome = os.Getenv("PIG_HOME")
	}

	cmd = newRootCmd()
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "pig", "models", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent pig passthrough: %v", err)
	}
	wantArgs := []string{"--agent-dir", agentDir, "models", "--json"}
	if !slices.Equal(capturedArgs, wantArgs) {
		t.Fatalf("pig passthrough args = %v, want %v", capturedArgs, wantArgs)
	}
	if capturedPiGHome != homeRoot {
		t.Fatalf("PIG_HOME during passthrough = %q, want %q", capturedPiGHome, homeRoot)
	}

	// 5. Explicit --agent-dir in passthrough args is preserved without duplication.
	capturedArgs = nil
	cmd = newRootCmd()
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "pig", "--agent-dir", "/custom/dir", "models"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent pig explicit --agent-dir: %v", err)
	}
	if !slices.Equal(capturedArgs, []string{"--agent-dir", "/custom/dir", "models"}) {
		t.Fatalf("explicit --agent-dir args = %v", capturedArgs)
	}

	// 6. `--inherit-pig-home` leaves args untouched and does not overwrite PIG_HOME.
	t.Setenv("PIG_HOME", "/existing/pig/home")
	capturedArgs = nil
	capturedPiGHome = ""
	cmd = newRootCmd()
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "--inherit-pig-home", "pig", "models"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent --inherit-pig-home pig: %v", err)
	}
	if !slices.Equal(capturedArgs, []string{"models"}) || capturedPiGHome != "/existing/pig/home" {
		t.Fatalf("inherit-pig-home got args=%v PIG_HOME=%q", capturedArgs, capturedPiGHome)
	}
}

func TestServeEmbeddedPiGHarnessInlineEndToEnd(t *testing.T) {
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range []string{
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Embedded CLI reply!"},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			"data: [DONE]\n\n",
		} {
			_, _ = io.WriteString(w, c)
		}
	}))
	defer mockLLM.Close()

	homeRoot := filepath.Join(t.TempDir(), "serve-pig-home")
	agentDir := filepath.Join(homeRoot, "agent")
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
}`, mockLLM.URL)
	if err := os.WriteFile(filepath.Join(agentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatalf("write models.json: %v", err)
	}

	home, err := ResolveHome(homeRoot)
	if err != nil {
		t.Fatalf("ResolveHome: %v", err)
	}
	cfg, err := LoadBotConfigWithOptions("", LoadConfigOptions{Home: home, NoGlobalConfig: true})
	if err != nil {
		t.Fatalf("LoadBotConfigWithOptions: %v", err)
	}
	cfg.Harness = "pig-embed"
	cfg.HarnessMode = "inline"
	cfg.HarnessWorkDir = t.TempDir()
	cfg.Model = "localmock/mock-1"

	backend, closeHarness, err := buildHarnessBackend(cfg)
	if err != nil {
		t.Fatalf("buildHarnessBackend: %v", err)
	}
	defer func() { _ = closeHarness() }()

	handler, err := newServeHandler(cfg, nil, backend)
	if err != nil {
		t.Fatalf("newServeHandler: %v", err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Verify /healthz reports harness metadata.
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), `"harness":"pig-embed"`) {
		t.Fatalf("unexpected /healthz: code=%d body=%s", resp.StatusCode, bodyBytes)
	}

	// Drive a live RTVI WebSocket turn against the embedded PiG harness.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	report, err := eval.RunRemoteWebSocketScenario(t.Context(), wsURL, eval.Scenario{
		Name: "embed-cli-e2e",
		Turns: []eval.Turn{{
			UserText:   "hello embedded agent",
			Assertions: []eval.Assertion{{Contains: "Embedded CLI reply!"}},
		}},
	})
	if err != nil {
		t.Fatalf("RunRemoteWebSocketScenario: %v", err)
	}
	if !report.Passed {
		t.Fatalf("expected embedded PiG scenario to pass, got %+v", report)
	}
}

func TestServeDurablePiGHarnessAndCLIApprovals(t *testing.T) {
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range []string{
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Durable CLI reply!"},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			"data: [DONE]\n\n",
		} {
			_, _ = io.WriteString(w, c)
		}
	}))
	defer mockLLM.Close()

	homeRoot := filepath.Join(t.TempDir(), "serve-durable-home")
	agentDir := filepath.Join(homeRoot, "agent")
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
}`, mockLLM.URL)
	if err := os.WriteFile(filepath.Join(agentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatalf("write models.json: %v", err)
	}

	// 1. Read-only `agent approvals --json` returns [] when no store exists yet.
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "approvals", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent approvals (empty): %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected [] when no durable store exists, got %q", out.String())
	}

	// 2. Serve with harness=pig-durable over SQLite and run an end-to-end RTVI turn.
	home, err := ResolveHome(homeRoot)
	if err != nil {
		t.Fatalf("ResolveHome: %v", err)
	}
	cfg, err := LoadBotConfigWithOptions("", LoadConfigOptions{Home: home, NoGlobalConfig: true})
	if err != nil {
		t.Fatalf("LoadBotConfigWithOptions: %v", err)
	}
	cfg.Harness = "pig-durable"
	cfg.HarnessMode = "inline"
	cfg.HarnessDurableStore = "sqlite"
	cfg.HarnessWorkDir = t.TempDir()
	cfg.Model = "localmock/mock-1"

	backend, closeHarness, err := buildHarnessBackend(cfg)
	if err != nil {
		t.Fatalf("buildHarnessBackend: %v", err)
	}
	handler, err := newServeHandler(cfg, nil, backend)
	if err != nil {
		_ = closeHarness()
		t.Fatalf("newServeHandler: %v", err)
	}
	srv := httptest.NewServer(handler)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	report, err := eval.RunRemoteWebSocketScenario(t.Context(), wsURL, eval.Scenario{
		Name: "durable-cli-e2e",
		Turns: []eval.Turn{{
			UserText:   "hello durable agent",
			Assertions: []eval.Assertion{{Contains: "Durable CLI reply!"}},
		}},
	})
	srv.Close()
	_ = closeHarness()
	if err != nil || !report.Passed {
		t.Fatalf("durable remote eval failed: err=%v report=%+v", err, report)
	}

	// 3. `pipego agent sessions --source durable --json` lists the persisted conversation.
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", homeRoot, "agent", "sessions", "--source", "durable", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent sessions --source durable: %v", err)
	}
	if !strings.Contains(out.String(), `"conv:`) {
		t.Fatalf("expected persisted durable conversation in agent sessions output: %s", out.String())
	}

	// 4. Park an approval in a fresh SQLite DB, then inspect & approve via CLI commands.
	apprHome := filepath.Join(t.TempDir(), "appr-home")
	apprDB := filepath.Join(apprHome, "agent", "durable", "state.db")
	faux := ai.NewFauxProvider(ai.FauxConfig{})
	faux.SetResponses([]ai.FauxResponseStep{
		ai.FauxStaticStep(ai.FauxResponse{
			Content:    []ai.FauxContentBlock{ai.FauxToolCall("bash", map[string]any{"command": "echo hi"}, &ai.FauxToolCallOptions{ID: "c1"})},
			StopReason: "toolUse",
		}),
	})
	models := ai.CreateModels()
	models.SetProvider(faux.Provider())

	parkedBackend := pigdur.NewBackend(pigdur.Config{
		StorageKind:               pigdur.StorageSQLite,
		StoragePath:               apprDB,
		Models:                    models,
		DisableBuiltinCodingTools: true,
		ExtraTools: []*pigdurable.ToolRegistration{{
			Name:        "bash",
			Description: "shell",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
			Execute: func(_ context.Context, _ any, _ pigdurable.ToolExecutionApi) (pigdurable.ToolExecutionResult, error) {
				return pigdurable.ToolExecutionResult{Output: []ai.ToolResultMessageContent{ai.TextContent{Text: "ok"}}}, nil
			},
		}},
		ApprovalPolicy: pigdur.ApprovalRisky,
	})
	ps, err := parkedBackend.Open(t.Context(), harness.SessionOptions{Provider: "faux", Model: "faux-1"})
	if err != nil {
		t.Fatalf("parkedBackend.Open: %v", err)
	}
	if err := ps.Prompt(t.Context(), "run echo", nil); err != nil {
		t.Fatalf("parked prompt: %v", err)
	}
	var approvalID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		items, pErr := parkedBackend.ListPendingApprovals(t.Context())
		if pErr == nil && len(items) == 1 {
			approvalID = items[0].ID
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_ = ps.Close()
	_ = parkedBackend.Close()
	if approvalID == "" {
		t.Fatalf("failed to park approval in sqlite db")
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", apprHome, "agent", "approvals", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent approvals: %v", err)
	}
	if !strings.Contains(out.String(), approvalID) {
		t.Fatalf("expected approval %q in CLI output, got %s", approvalID, out.String())
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", apprHome, "agent", "approve", approvalID})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("agent approve %s: %v", approvalID, err)
	}
	if !strings.Contains(out.String(), "delivered") {
		t.Fatalf("expected delivered output from agent approve, got %q", out.String())
	}
}
