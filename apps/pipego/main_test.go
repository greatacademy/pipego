package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIVersionEvalSmokeAndSmartTurn(t *testing.T) {
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"version"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version failed: %v", err)
	}
	if !strings.Contains(out.String(), "pipego ") {
		t.Fatalf("unexpected version output: %q", out.String())
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval-smoke"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval-smoke failed: %v", err)
	}
	if !strings.Contains(out.String(), `"passed": true`) {
		t.Fatalf("expected smoke eval to pass, got: %s", out.String())
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"smartturn"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("smartturn failed: %v", err)
	}
	if !strings.Contains(out.String(), `"probability"`) {
		t.Fatalf("expected smartturn JSON output, got: %s", out.String())
	}
}

func TestCLIServeAndRemoteEvalEndToEnd(t *testing.T) {
	cfg, err := LoadBotConfig("")
	if err != nil {
		t.Fatalf("LoadBotConfig: %v", err)
	}
	handler, err := NewServeHandler(cfg)
	if err != nil {
		t.Fatalf("NewServeHandler: %v", err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Verify /healthz endpoint.
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}

	// Write a YAML scenario and evaluate against live `pipego serve` via `--bot-url`.
	scenarioPath := filepath.Join(t.TempDir(), "scenario.yaml")
	yamlBody := `scenarios:
  - name: live-serve-check
    turns:
      - user_text: "hello remote"
        assertions:
          - contains: "Ack: hello remote"
`
	if err := os.WriteFile(scenarioPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatalf("write scenario: %v", err)
	}

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval", "--bot-url", wsURL, "--concurrency", "2", scenarioPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("remote eval failed: %v\noutput: %s", err, out.String())
	}
	if !strings.Contains(out.String(), `"passed":true`) {
		t.Fatalf("expected remote eval JSONL pass, got: %s", out.String())
	}
}

func TestCLIInitScaffoldsProject(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my-voice-bot")
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"init", "my-voice-bot", "--dir", dir})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	for _, f := range []string{"go.mod", "main.go", "bot.yaml", "Dockerfile", "README.md"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatalf("expected scaffolded file %q: %v", f, err)
		}
	}
}
