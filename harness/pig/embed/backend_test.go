package embed_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Pi-in-Go/PiG/coding/extension"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/harness"
	pigembed "github.com/greatacademy/pipego/harness/pig/embed"
	"github.com/greatacademy/pipego/pipeline"
)

func TestAppHomeResolutionIsolationAndSessionListing(t *testing.T) {
	tmp := t.TempDir()

	// 1. Explicit HomeDir isolates AgentDir/SessionDir/CacheDir.
	home, err := pigembed.ResolveAppHome(pigembed.AppHomeConfig{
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

	// 2. App-specific env var takes precedence over OS default.
	envHome := filepath.Join(tmp, "env-home")
	t.Setenv("MY_DESKTOP_APP_HOME", envHome)
	resolvedEnv, err := pigembed.ResolveAppHome(pigembed.AppHomeConfig{AppName: "my-desktop-app"})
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
	inherited, err := pigembed.ResolveAppHome(pigembed.AppHomeConfig{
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
	list, err := pigembed.ListSessions(home.SessionDir)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(list) != 1 || list[0].ID != "sess-001" || list[0].Name != "Fix WebRTC ICE" || list[0].CWD != "/work/repo" || list[0].MessageCount != 2 {
		t.Fatalf("unexpected session summary: %+v", list)
	}
}

func TestEmbeddedPiGBackendIsolatedAppHomeModeAAndUIBridge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		chunks := []string{
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello from "},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"embedded PiG!"},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			"data: [DONE]\n\n",
		}
		for _, c := range chunks {
			_, _ = io.WriteString(w, c)
		}
	}))
	defer srv.Close()

	appRoot := filepath.Join(t.TempDir(), "my-desktop-app")
	homeCfg := pigembed.AppHomeConfig{
		AppName: "my-desktop-app",
		HomeDir: appRoot,
	}
	home, err := pigembed.ResolveAppHome(homeCfg)
	if err != nil {
		t.Fatalf("ResolveAppHome: %v", err)
	}
	if err := home.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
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
	if err := os.WriteFile(filepath.Join(home.AgentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatalf("write models.json: %v", err)
	}

	backend := pigembed.NewBackend(pigembed.Config{
		Home:             homeCfg,
		InMemorySettings: true,
		NoTools:          "all",
	})
	defer func() { _ = backend.Close() }()

	sess, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:      t.TempDir(),
		Provider:     "localmock",
		Model:        "mock-1",
		SystemPrompt: "Be concise.",
		SessionName:  "Desktop Voice Session",
	})
	if err != nil {
		t.Fatalf("embed.Backend.Open: %v", err)
	}
	defer func() { _ = sess.Close() }()

	embedSess, ok := sess.(*pigembed.Session)
	if !ok {
		t.Fatalf("expected *embed.Session, got %T", sess)
	}
	if embedSess.Home().AgentDir != home.AgentDir || embedSess.Home().SessionDir != home.SessionDir {
		t.Fatalf("AppHome mismatch: got %+v, want %+v", embedSess.Home(), home)
	}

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

	if !gotEnd || gotText != "Hello from embedded PiG!" {
		t.Fatalf("unexpected embedded PiG Mode A output: end=%v text=%q", gotEnd, gotText)
	}

	st, err := sess.State(t.Context())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if st.Provider != "localmock" || st.ModelID != "mock-1" || st.SessionID == "" {
		t.Fatalf("unexpected session state: %+v", st)
	}
	if st.SessionFile != "" && !strings.HasPrefix(st.SessionFile, home.SessionDir) {
		t.Fatalf("session file %q leaked outside isolated SessionDir %q", st.SessionFile, home.SessionDir)
	}

	// Verify RTVIBridge + WithSessionLister lists persisted sessions from isolated AppHome.
	bridge := harness.NewRTVIBridge(sess, harness.WithSessionLister(embedSess.ListSessions))
	listed, err := bridge.HandleClientMessage(t.Context(), harness.CmdAgentSessionList, nil)
	if err != nil {
		t.Fatalf("HandleClientMessage session.list: %v", err)
	}
	m, _ := listed.(map[string]any)
	summaries, _ := m["sessions"].([]harness.SessionSummary)
	if len(summaries) == 0 {
		t.Fatalf("expected persisted JSONL sessions via WithSessionLister, got %+v", listed)
	}

	// Verify interactive extension.UIContext Confirm dialog bridges via UIRequest -> RespondUI.
	confirmCh := make(chan bool, 1)
	go func() {
		okVal, cErr := embedSess.UIContext().Confirm(t.Context(), "Approve edit", "Write main.go?", extension.ExtensionUIDialogOptions{})
		if cErr == nil {
			confirmCh <- okVal
		}
	}()

	deadline = time.Now().Add(2 * time.Second)
	var reqID string
	for time.Now().Before(deadline) && reqID == "" {
		for _, f := range h.Downstream() {
			tm, ok := f.(*frames.TransportMessageUrgentFrame)
			if !ok {
				continue
			}
			if reqID = extractUIRequestID(tm.Message); reqID != "" {
				break
			}
		}
		if reqID == "" {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if reqID == "" {
		t.Fatalf("expected interactive Confirm dialog to emit agent.ui.request")
	}

	approved := true
	if err := sess.RespondUI(t.Context(), harness.UIResponse{ID: reqID, Confirmed: &approved}); err != nil {
		t.Fatalf("RespondUI: %v", err)
	}
	select {
	case got := <-confirmCh:
		if !got {
			t.Fatalf("Confirm returned false, want true")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Confirm dialog response")
	}
}

func extractUIRequestID(msg any) string {
	type payload struct {
		Type string `json:"type"`
		Data struct {
			T string `json:"t"`
			D struct {
				ID     string `json:"id"`
				Method string `json:"method"`
			} `json:"d"`
		} `json:"data"`
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return ""
	}
	var p payload
	if json.Unmarshal(raw, &p) == nil && p.Type == "server-message" && p.Data.T == harness.MsgAgentUIRequest && p.Data.D.Method == "confirm" {
		return p.Data.D.ID
	}
	return ""
}

func TestEmbeddedPiGBackendSharedModelRuntimeAcrossConcurrentSessions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range []string{
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":null}]}` + "\n\n",
			`data: {"id":"cmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			"data: [DONE]\n\n",
		} {
			_, _ = io.WriteString(w, c)
		}
	}))
	defer srv.Close()

	appRoot := filepath.Join(t.TempDir(), "multi-session-app")
	homeCfg := pigembed.AppHomeConfig{
		AppName: "multi-session-app",
		HomeDir: appRoot,
	}
	home, err := pigembed.ResolveAppHome(homeCfg)
	if err != nil {
		t.Fatalf("ResolveAppHome: %v", err)
	}
	if err := home.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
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
	if err := os.WriteFile(filepath.Join(home.AgentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatalf("write models.json: %v", err)
	}

	backend := pigembed.NewBackend(pigembed.Config{
		Home:             homeCfg,
		InMemorySettings: true,
		NoTools:          "all",
	})
	if backend.ModelRuntime() != nil {
		t.Fatalf("expected ModelRuntime to initialize lazily on first Open")
	}

	workA := t.TempDir()
	workB := t.TempDir()

	sA, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:   workA,
		Provider:  "localmock",
		Model:     "mock-1",
		NoSession: true,
	})
	if err != nil {
		t.Fatalf("Open session A: %v", err)
	}
	sB, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:   workB,
		Provider:  "localmock",
		Model:     "mock-1",
		NoSession: true,
	})
	if err != nil {
		_ = sA.Close()
		t.Fatalf("Open session B: %v", err)
	}

	esA := sA.(*pigembed.Session)
	esB := sB.(*pigembed.Session)

	sharedRT := backend.ModelRuntime()
	if sharedRT == nil {
		t.Fatalf("expected non-nil shared ModelRuntime after Open")
	}
	if esA.ModelRuntime() != sharedRT || esB.ModelRuntime() != sharedRT {
		t.Fatalf("expected both sessions to share Backend ModelRuntime: A=%p B=%p backend=%p", esA.ModelRuntime(), esB.ModelRuntime(), sharedRT)
	}
	if esA.PiGSession().ID() == esB.PiGSession().ID() {
		t.Fatalf("expected distinct session IDs for concurrent sessions")
	}

	// Closing session A must leave the shared ModelRuntime usable by session B.
	if err := sA.Close(); err != nil {
		t.Fatalf("close session A: %v", err)
	}
	if err := sB.Prompt(t.Context(), "still alive?", nil); err != nil {
		t.Fatalf("session B Prompt after A closed: %v", err)
	}
	deadline := time.After(5 * time.Second)
	var settled bool
	var gotText string
	for !settled {
		select {
		case ev, ok := <-sB.Events():
			if !ok {
				t.Fatalf("session B events closed prematurely")
			}
			if ev.Type == harness.EventTextDelta {
				gotText += ev.Text
			}
			if ev.Type == harness.EventAgentSettled {
				settled = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for session B settle")
		}
	}
	if gotText != "ok" {
		t.Fatalf("session B text = %q, want ok", gotText)
	}
	if err := sB.Close(); err != nil {
		t.Fatalf("close session B: %v", err)
	}

	// Closing Backend releases owned ModelRuntime and rejects further Open calls.
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close: %v", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("second backend.Close should be idempotent: %v", err)
	}
	if _, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:   workA,
		Provider:  "localmock",
		Model:     "mock-1",
		NoSession: true,
	}); err == nil {
		t.Fatalf("expected Open after Backend.Close to fail")
	}
}
