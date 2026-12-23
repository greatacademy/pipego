package harness_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/harness"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/rtvi"
	"github.com/greatacademy/pipego/worker"
)

func TestAppHomeResolutionIsolationAndSessionListing(t *testing.T) {
	tmp := t.TempDir()

	// 1. Explicit HomeDir isolates AgentDir/SessionDir/CacheDir and Env().
	home, err := harness.ResolveAppHome(harness.AppHomeConfig{
		AppName: "voice-studio",
		HomeDir: filepath.Join(tmp, "studio-home"),
	})
	if err != nil {
		t.Fatalf("ResolveAppHome: %v", err)
	}
	if home.InheritedPiG {
		t.Fatalf("expected isolated home, got InheritedPiG=true")
	}
	if err := home.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	for _, d := range []string{home.RootDir, home.AgentDir, home.SessionDir, home.CacheDir} {
		st, statErr := os.Stat(d)
		if statErr != nil || !st.IsDir() {
			t.Fatalf("expected dir %q to exist: %v", d, statErr)
		}
	}
	envJoined := strings.Join(home.Env(), "\n")
	if !strings.Contains(envJoined, "PIG_HOME="+home.RootDir) || !strings.Contains(envJoined, "PIG_CODING_AGENT_DIR="+home.AgentDir) {
		t.Fatalf("unexpected AppHome.Env(): %v", home.Env())
	}

	// 2. App-specific env var takes precedence over OS default.
	envHome := filepath.Join(tmp, "env-home")
	t.Setenv("MY_DESKTOP_APP_HOME", envHome)
	resolvedEnv, err := harness.ResolveAppHome(harness.AppHomeConfig{AppName: "my-desktop-app"})
	if err != nil {
		t.Fatalf("ResolveAppHome via env: %v", err)
	}
	if resolvedEnv.RootDir != envHome {
		t.Fatalf("RootDir = %q, want %q", resolvedEnv.RootDir, envHome)
	}

	// 3. Opt-in InheritPiGHome honors PIG_HOME and PIG_CODING_AGENT_DIR.
	pigHome := filepath.Join(tmp, "pig-root")
	pigAgent := filepath.Join(tmp, "pig-custom-agent")
	t.Setenv("PIG_HOME", pigHome)
	t.Setenv("PIG_CODING_AGENT_DIR", pigAgent)
	inherited, err := harness.ResolveAppHome(harness.AppHomeConfig{
		AppName:        "unused-when-inherited",
		InheritPiGHome: true,
	})
	if err != nil {
		t.Fatalf("ResolveAppHome InheritPiGHome: %v", err)
	}
	if !inherited.InheritedPiG || inherited.RootDir != pigHome || inherited.AgentDir != pigAgent {
		t.Fatalf("unexpected inherited home: %+v", inherited)
	}

	// 4. ListSessions discovers nested PiG JSONL session files and parses metadata.
	sub := filepath.Join(home.SessionDir, "proj-a")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatalf("mkdir session subdir: %v", err)
	}
	s1 := filepath.Join(sub, "s1.jsonl")
	body := strings.Join([]string{
		`{"type":"session","id":"sess-001","cwd":"/work/repo","timestamp":"2026-12-22T10:00:00Z"}`,
		`{"type":"session_info","name":"Fix WebRTC ICE"}`,
		`{"type":"message","message":{"role":"user","content":"hello"}}`,
		`{"type":"message","message":{"role":"assistant","content":"hi"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(s1, []byte(body), 0o600); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}
	list, err := harness.ListSessions(home.SessionDir)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(list) != 1 || list[0].ID != "sess-001" || list[0].Name != "Fix WebRTC ICE" || list[0].CWD != "/work/repo" || list[0].MessageCount != 2 {
		t.Fatalf("unexpected session summary: %+v", list)
	}
}

// startMockPiGRPCServer serves the Pi 1.9.0 / PiG JSONL RPC protocol over any
// io.ReadWriteCloser (works for both io.Pipe and real Unix domain sockets).
func startMockPiGRPCServer(t *testing.T, r io.Reader, w io.Writer) *mockPiGRPCState {
	t.Helper()
	st := &mockPiGRPCState{}
	go func() {
		br := bufio.NewReader(r)
		var writeMu sync.Mutex
		send := func(obj any) {
			b, _ := json.Marshal(obj)
			b = append(b, '\n')
			writeMu.Lock()
			_, _ = w.Write(b)
			writeMu.Unlock()
		}
		for {
			line, err := br.ReadBytes('\n')
			if err != nil {
				return
			}
			var cmd map[string]any
			if json.Unmarshal(line, &cmd) != nil {
				continue
			}
			id, _ := cmd["id"].(string)
			cmdType, _ := cmd["type"].(string)

			switch cmdType {
			case "prompt":
				msg, _ := cmd["message"].(string)
				st.mu.Lock()
				st.prompts = append(st.prompts, msg)
				st.streaming = true
				st.mu.Unlock()
				send(map[string]any{"id": id, "type": "response", "command": "prompt", "success": true, "data": map[string]any{"disposition": "started"}})

				go func(promptText string) {
					send(map[string]any{"type": "agent_start"})
					if strings.Contains(promptText, "trigger-error") {
						send(map[string]any{
							"type": "message_end",
							"message": map[string]any{
								"role":         "assistant",
								"stopReason":   "error",
								"errorMessage": "provider is not configured: mock",
							},
						})
						send(map[string]any{"type": "agent_settled", "aborted": false})
						st.setStreaming(false)
						return
					}
					send(map[string]any{
						"type": "message_update",
						"assistantMessageEvent": map[string]any{
							"type":  "thinking_delta",
							"delta": "checking files...",
						},
					})
					dur := int64(42)
					send(map[string]any{
						"type":       "tool_execution_start",
						"toolCallId": "tc-1",
						"toolName":   "bash",
						"toolLabel":  "Run tests",
						"args":       map[string]any{"command": "go test ./..."},
					})
					if strings.Contains(promptText, "need-approval") {
						send(map[string]any{
							"type":    "extension_ui_request",
							"id":      "ui-42",
							"method":  "confirm",
							"title":   "Approve command",
							"message": "Run go test?",
						})
					}
					send(map[string]any{
						"type":       "tool_execution_end",
						"toolCallId": "tc-1",
						"toolName":   "bash",
						"result":     map[string]any{"content": []map[string]any{{"type": "text", "text": "PASS"}}},
						"isError":    false,
						"durationMs": dur,
					})
					send(map[string]any{
						"type": "message_update",
						"assistantMessageEvent": map[string]any{
							"type":  "text_delta",
							"delta": "Done: " + promptText,
						},
					})
					send(map[string]any{"type": "agent_settled", "aborted": false})
					st.setStreaming(false)
				}(msg)

			case "steer":
				msg, _ := cmd["message"].(string)
				st.mu.Lock()
				st.steers = append(st.steers, msg)
				st.mu.Unlock()
				send(map[string]any{"id": id, "type": "response", "command": "steer", "success": true, "data": map[string]any{"disposition": "queued"}})

			case "follow_up":
				msg, _ := cmd["message"].(string)
				st.mu.Lock()
				st.followUps = append(st.followUps, msg)
				st.mu.Unlock()
				send(map[string]any{"id": id, "type": "response", "command": "follow_up", "success": true, "data": map[string]any{"disposition": "queued"}})

			case "abort":
				st.mu.Lock()
				st.aborts++
				st.streaming = false
				st.mu.Unlock()
				send(map[string]any{"id": id, "type": "response", "command": "abort", "success": true})

			case "extension_ui_response":
				st.mu.Lock()
				st.uiResponses = append(st.uiResponses, cmd)
				st.mu.Unlock()

			case "get_state":
				st.mu.Lock()
				streaming := st.streaming
				st.mu.Unlock()
				send(map[string]any{
					"id":      id,
					"type":    "response",
					"command": "get_state",
					"success": true,
					"data": map[string]any{
						"sessionId":     "sess-mock",
						"thinkingLevel": "medium",
						"isStreaming":   streaming,
						"model":         map[string]any{"provider": "openai", "id": "gpt-5"},
					},
				})

			case "get_session_stats":
				send(map[string]any{
					"id":      id,
					"type":    "response",
					"command": "get_session_stats",
					"success": true,
					"data": map[string]any{
						"sessionId":     "sess-mock",
						"totalMessages": 4,
						"cost":          0.012,
						"tokens":        map[string]any{"input": 100, "output": 50, "total": 150},
						"contextUsage":  map[string]any{"contextWindow": 128000, "percent": 0.12},
					},
				})

			case "compact":
				send(map[string]any{"id": id, "type": "response", "command": "compact", "success": true, "data": map[string]any{"summary": "Compacted context"}})

			case "set_model", "set_thinking_level", "switch_session":
				send(map[string]any{"id": id, "type": "response", "command": cmdType, "success": true, "data": map[string]any{}})

			case "fork":
				send(map[string]any{"id": id, "type": "response", "command": "fork", "success": true, "data": map[string]any{"text": "forked text"}})
			}
		}
	}()
	return st
}

type mockPiGRPCState struct {
	mu          sync.Mutex
	streaming   bool
	prompts     []string
	steers      []string
	followUps   []string
	aborts      int
	uiResponses []map[string]any
}

func (m *mockPiGRPCState) setStreaming(v bool) {
	m.mu.Lock()
	m.streaming = v
	m.mu.Unlock()
}

func TestRPCUnixSocketModeAInlineAndRTVIBridge(t *testing.T) {
	// macOS limits Unix domain socket paths to 104 bytes, so use /tmp directly.
	sockDir, err := os.MkdirTemp("/tmp", "pg-rpc-")
	if err != nil {
		t.Fatalf("mkdir temp sock dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "pig.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	stateCh := make(chan *mockPiGRPCState, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		stateCh <- startMockPiGRPCServer(t, conn, conn)
	}()

	backend := harness.NewRPCBackend(harness.RPCConfig{SocketPath: sockPath})
	sess, err := backend.Open(t.Context(), harness.SessionOptions{})
	if err != nil {
		t.Fatalf("RPCBackend.Open(unix): %v", err)
	}
	defer func() { _ = sess.Close() }()

	mockState := <-stateCh

	// Verify Mode A inline processor translates events into LLM/Tool/RTVI frames
	// while keeping thinking deltas off TTS (only on RTVI server-message).
	proc := harness.NewProcessor(sess, harness.ProcessorConfig{
		InterruptPolicy: harness.InterruptSteer,
	})
	h, err := pipeline.NewHarness(t.Context(), proc)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	if err := h.Push(t.Context(), frames.NewTranscriptionFrame("fix tests need-approval", "u1", "")); err != nil {
		t.Fatalf("Push TranscriptionFrame: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var gotText string
	var gotToolStart, gotToolEnd, gotRTVIThinking, gotUIReq, gotEnd bool
	for time.Now().Before(deadline) {
		gotText = ""
		gotToolStart, gotToolEnd, gotRTVIThinking, gotUIReq, gotEnd = false, false, false, false, false
		for _, f := range h.Downstream() {
			switch v := f.(type) {
			case *frames.LLMTextFrame:
				gotText += v.Text
			case *frames.FunctionCallInProgressFrame:
				if v.FunctionName == "bash" {
					gotToolStart = true
				}
			case *frames.FunctionCallResultFrame:
				if v.FunctionName == "bash" {
					gotToolEnd = true
				}
			case *frames.LLMFullResponseEndFrame:
				gotEnd = true
			case *frames.TransportMessageUrgentFrame:
				if msg, ok := v.Message.(rtvi.Message); ok && msg.Type == "server-message" {
					if m, ok := msg.Data.(map[string]any); ok {
						switch m["t"] {
						case harness.MsgAgentThinking:
							gotRTVIThinking = true
						case harness.MsgAgentUIRequest:
							gotUIReq = true
						}
					}
				}
			}
		}
		if gotEnd && gotText != "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if !gotEnd || gotText != "Done: fix tests need-approval" {
		t.Fatalf("unexpected Mode A output: end=%v text=%q", gotEnd, gotText)
	}
	if !gotToolStart || !gotToolEnd || !gotRTVIThinking || !gotUIReq {
		t.Fatalf("expected tool/thinking/ui events: toolStart=%v toolEnd=%v thinking=%v uiReq=%v",
			gotToolStart, gotToolEnd, gotRTVIThinking, gotUIReq)
	}

	// Verify provider error on message_end surfaces as upstream ErrorFrame.
	if err := h.Push(t.Context(), frames.NewTranscriptionFrame("trigger-error", "u1", "")); err != nil {
		t.Fatalf("Push error trigger: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	var gotUpstreamErr bool
	for time.Now().Before(deadline) {
		for _, f := range h.Upstream() {
			if ef, ok := f.(*frames.ErrorFrame); ok && strings.Contains(ef.Message, "provider is not configured") {
				gotUpstreamErr = true
			}
		}
		if gotUpstreamErr {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !gotUpstreamErr {
		t.Fatalf("expected upstream ErrorFrame for PiG stopReason=error")
	}

	// Verify RTVIBridge handles client-message approvals, state, stats, and steer.
	home, _ := harness.ResolveAppHome(harness.AppHomeConfig{HomeDir: t.TempDir()})
	bridge := harness.NewRTVIBridge(sess, home)
	confirmed := true
	if _, err := bridge.HandleClientMessage(t.Context(), harness.CmdAgentUIResponse, harness.UIResponse{
		ID:        "ui-42",
		Confirmed: &confirmed,
	}); err != nil {
		t.Fatalf("HandleClientMessage ui.response: %v", err)
	}
	stAny, err := bridge.HandleClientMessage(t.Context(), harness.CmdAgentState, nil)
	if err != nil {
		t.Fatalf("HandleClientMessage state: %v", err)
	}
	st, ok := stAny.(harness.SessionState)
	if !ok || st.SessionID != "sess-mock" || st.ModelID != "gpt-5" {
		t.Fatalf("unexpected state: %+v", stAny)
	}
	if _, err := bridge.HandleClientMessage(t.Context(), harness.CmdAgentSteer, map[string]any{"message": "skip slow tests"}); err != nil {
		t.Fatalf("HandleClientMessage steer: %v", err)
	}
	mockState.mu.Lock()
	steers := append([]string(nil), mockState.steers...)
	uiResps := len(mockState.uiResponses)
	mockState.mu.Unlock()
	if len(steers) != 1 || steers[0] != "skip slow tests" || uiResps != 1 {
		t.Fatalf("expected steer + ui_response on server, got steers=%v uiResps=%d", steers, uiResps)
	}
}

func TestModeBAsyncWorkerAndDelegationTools(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	mockState := startMockPiGRPCServer(t, c2sR, s2cW)

	sess := harness.NewRPCSessionFromIO(s2cR, c2sW, func() error {
		_ = c2sW.Close()
		_ = s2cW.Close()
		return nil
	}, harness.RPCConfig{})
	defer func() { _ = sess.Close() }()

	bgWorker := harness.NewWorker(sess, harness.WorkerConfig{Name: "coding-agent"})
	fgCaller := worker.NewBaseWorker("voice-frontend")

	runner := worker.NewRunner(worker.WithAutoEnd(false))
	runner.AddWorkers(fgCaller, bgWorker)

	runCtx, cancel := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	defer func() {
		cancel()
		<-runDone
	}()

	ready := make(chan struct{}, 2)
	runner.Registry().Watch("coding-agent", func() { ready <- struct{}{} })
	runner.Registry().Watch("voice-frontend", func() { ready <- struct{}{} })
	<-ready
	<-ready

	var (
		mu      sync.Mutex
		updates []harness.TaskUpdate
	)
	lctx := llm.NewContext()
	harness.RegisterDelegationTools(lctx, fgCaller, "coding-agent", harness.DelegationOptions{
		Async: false,
		OnUpdate: func(u harness.TaskUpdate) {
			mu.Lock()
			updates = append(updates, u)
			mu.Unlock()
		},
	})

	// Execute dispatch_agent_task via llm.Context tool registry.
	out, err := lctx.InvokeTool(runCtx, "dispatch_agent_task", map[string]any{"task": "audit modules"})
	if err != nil {
		t.Fatalf("dispatch_agent_task failed: %v", err)
	}
	res, ok := out.(harness.TaskResult)
	if !ok || res.Reply != "Done: audit modules" || res.ToolCalls != 1 {
		t.Fatalf("unexpected TaskResult: %#v", out)
	}

	mu.Lock()
	gotUpdates := len(updates)
	mu.Unlock()
	if gotUpdates < 3 {
		t.Fatalf("expected streaming TaskUpdates (started/tool/text/settled), got %d", gotUpdates)
	}

	// Execute steer_agent_task and cancel_agent_task tools.
	if _, err := lctx.InvokeTool(runCtx, "steer_agent_task", map[string]any{"message": "focus on tests"}); err != nil {
		t.Fatalf("steer_agent_task: %v", err)
	}
	if _, err := lctx.InvokeTool(runCtx, "cancel_agent_task", nil); err != nil {
		t.Fatalf("cancel_agent_task: %v", err)
	}

	mockState.mu.Lock()
	if len(mockState.steers) != 1 || mockState.aborts != 1 {
		t.Fatalf("expected 1 steer and 1 abort, got steers=%v aborts=%d", mockState.steers, mockState.aborts)
	}
	mockState.mu.Unlock()
}
