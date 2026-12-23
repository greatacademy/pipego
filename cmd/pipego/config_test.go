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

func TestTOMLEnvHierarchicalConfigAndWebRTCUI(t *testing.T) {
	t.Setenv(EnvPipeGoHome, t.TempDir())
	tomlPath := filepath.Join(t.TempDir(), "bot.toml")
	tomlContent := `
# Sample PipeGo TOML config
addr = ":8088"
transport = "webrtc"
stt = "gladia"
llm = "sambanova"
tts = "rime"
vad_enabled = true
vad_stop_secs = 0.65
smartturn_enabled = true
`
	if err := os.WriteFile(tomlPath, []byte(tomlContent), 0o600); err != nil {
		t.Fatalf("write toml: %v", err)
	}
	t.Setenv("PIPEGO_LLM", "echo")
	t.Setenv("PIPEGO_TTS", "none")
	t.Setenv("PIPEGO_STT", "none")

	cfg, err := LoadBotConfig(tomlPath)
	if err != nil {
		t.Fatalf("LoadBotConfig(TOML): %v", err)
	}
	if cfg.Addr != ":8088" || cfg.Transport != "webrtc" || !cfg.VADEnabled || cfg.VADStopSecs != 0.65 || !cfg.SmartTurnEnabled {
		t.Fatalf("unexpected parsed TOML config: %+v", cfg)
	}
	if cfg.LLM != "echo" || cfg.TTS != "none" || cfg.STT != "none" {
		t.Fatalf("expected PIPEGO_* env overrides to win over TOML file, got %+v", cfg)
	}

	handler, err := NewServeHandler(cfg)
	if err != nil {
		t.Fatalf("NewServeHandler: %v", err)
	}

	// Verify /healthz offline via httptest.NewRecorder (zero socket bind required).
	recHealth := httptest.NewRecorder()
	handler.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recHealth.Code != http.StatusOK || !strings.Contains(recHealth.Body.String(), `"smartturn":true`) {
		t.Fatalf("unexpected /healthz response: code=%d body=%s", recHealth.Code, recHealth.Body.String())
	}

	// Verify GET /webrtc-ui developer playground is mounted.
	recUI := httptest.NewRecorder()
	handler.ServeHTTP(recUI, httptest.NewRequest(http.MethodGet, "/webrtc-ui", nil))
	if recUI.Code != http.StatusOK || !strings.Contains(recUI.Body.String(), "PipeGo WebRTC") {
		t.Fatalf("unexpected /webrtc-ui response: code=%d body=%s", recUI.Code, recUI.Body.String())
	}

	// Verify `pipego run --help` is registered on root CLI.
	var out bytes.Buffer
	root := newRootCmd()
	root.SetOut(&out)
	root.SetArgs([]string{"run", "--help"})
	if err := root.Execute(); err != nil {
		t.Fatalf("pipego run --help failed: %v", err)
	}
	if !strings.Contains(out.String(), "--smartturn") || !strings.Contains(out.String(), "--vad") {
		t.Fatalf("expected --vad and --smartturn flags in pipego run --help: %s", out.String())
	}
}
