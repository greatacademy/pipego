package coding_test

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
	"github.com/greatacademy/pipego/harness/coding"
	"github.com/greatacademy/pipego/pipeline"
)

func TestEmbeddedPiGBackendIsolatedAppHomeModeAAndUIBridge(t *testing.T) {
	// 1. Local OpenAI-compatible SSE mock server driven by real PiG/coding in-process.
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

	// 2. Configure an isolated monolithic AppHome (never touches ~/.pig).
	appRoot := filepath.Join(t.TempDir(), "my-desktop-app")
	home, err := harness.ResolveAppHome(harness.AppHomeConfig{
		AppName: "my-desktop-app",
		HomeDir: appRoot,
	})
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

	workDir := t.TempDir()
	backend := coding.NewBackend(coding.Config{
		Home:             harness.AppHomeConfig{AppName: "my-desktop-app", HomeDir: appRoot},
		InMemorySettings: true,
		NoTools:          "all",
	})

	sess, err := backend.Open(t.Context(), harness.SessionOptions{
		WorkDir:      workDir,
		Provider:     "localmock",
		Model:        "mock-1",
		SystemPrompt: "Be concise.",
		SessionName:  "Desktop Voice Session",
	})
	if err != nil {
		t.Fatalf("coding.Backend.Open: %v", err)
	}
	defer func() { _ = sess.Close() }()

	codingSess, ok := sess.(*coding.Session)
	if !ok {
		t.Fatalf("expected *coding.Session, got %T", sess)
	}
	if codingSess.Home().AgentDir != home.AgentDir || codingSess.Home().SessionDir != home.SessionDir {
		t.Fatalf("AppHome mismatch: got %+v, want %+v", codingSess.Home(), home)
	}

	// 3. Drive the real embedded PiG session through Mode A harness.Processor.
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

	// 4. Verify live State/Stats and persisted JSONL session inside isolated AppHome.SessionDir.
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

	persisted, err := harness.ListSessions(home.SessionDir)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(persisted) == 0 {
		t.Fatalf("expected at least 1 persisted JSONL session under %q", home.SessionDir)
	}

	// 5. Verify interactive extension.UIContext Confirm dialog bridges via UIRequest -> RespondUI.
	confirmCh := make(chan bool, 1)
	go func() {
		okVal, cErr := codingSess.UIContext().Confirm(t.Context(), "Approve edit", "Write main.go?", extension.ExtensionUIDialogOptions{})
		if cErr == nil {
			confirmCh <- okVal
		}
	}()

	// Wait for the UIRequest frame to surface on the downstream pipeline as an RTVI server-message.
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
