package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/greatacademy/pipego/worker"
)

func TestMain(m *testing.M) {
	var cleanupDir string
	if os.Getenv(EnvPipegoHome) == "" {
		if dir, err := os.MkdirTemp("", "pipego-cli-test-*"); err == nil {
			_ = os.Setenv(EnvPipegoHome, dir)
			cleanupDir = dir
		}
	}
	code := m.Run()
	if cleanupDir != "" {
		_ = os.RemoveAll(cleanupDir)
	}
	os.Exit(code)
}

func TestCLIVersionAndEvalSmoke(t *testing.T) {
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
	cmd.SetArgs([]string{"eval", "smoke"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval smoke failed: %v", err)
	}
	if !strings.Contains(out.String(), `"passed": true`) {
		t.Fatalf("expected smoke eval to pass, got: %s", out.String())
	}
}

func TestCLIServeAndRemoteEvalEndToEnd(t *testing.T) {
	t.Setenv(EnvPipegoHome, t.TempDir())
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

	// Verify /healthz and /readyz endpoints.
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}
	readyResp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d, want 200", readyResp.StatusCode)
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
	for _, f := range []string{"go.mod", "main.go", "bot.yaml", ".env.example", "AGENTS.md", "Dockerfile", "README.md"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatalf("expected scaffolded file %q: %v", f, err)
		}
	}

	// Realtime + Google scaffold generates matching bot.yaml and GEMINI_API_KEY in .env.example.
	rtDir := filepath.Join(t.TempDir(), "rt-bot")
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"init", "rt-bot", "--dir", rtDir, "--mode", "realtime", "--realtime", "google", "--transport", "webrtc"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("init realtime failed: %v", err)
	}
	envRaw, err := os.ReadFile(filepath.Join(rtDir, ".env.example"))
	if err != nil || !strings.Contains(string(envRaw), "GEMINI_API_KEY=") {
		t.Fatalf("expected GEMINI_API_KEY in .env.example, got %q (err=%v)", envRaw, err)
	}
	yamlRaw, err := os.ReadFile(filepath.Join(rtDir, "bot.yaml"))
	if err != nil || !strings.Contains(string(yamlRaw), "mode: realtime") || !strings.Contains(string(yamlRaw), "realtime_provider: google") {
		t.Fatalf("unexpected realtime bot.yaml: %s", yamlRaw)
	}
}

func TestCLIListDoctorVersionAndEvalSuiteJudge(t *testing.T) {
	t.Setenv(EnvPipegoHome, t.TempDir())
	// 1. version --json
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"version", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("version --json: %v", err)
	}
	if !strings.Contains(out.String(), `"go_version"`) {
		t.Fatalf("unexpected version json: %s", out.String())
	}

	// 2. list realtime --json
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"list", "realtime", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("list realtime: %v", err)
	}
	if !strings.Contains(out.String(), `"openai"`) || !strings.Contains(out.String(), `"google"`) {
		t.Fatalf("unexpected list realtime output: %s", out.String())
	}

	// 3. doctor --json
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"doctor", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("doctor --json: %v", err)
	}
	if !strings.Contains(out.String(), `"silero-vad-wasm"`) || !strings.Contains(out.String(), `"smartturn-v3.2"`) {
		t.Fatalf("unexpected doctor output: %s", out.String())
	}

	// 4. eval run --save-reports --format table -> offline eval judge
	tmp := t.TempDir()
	scenarioPath := filepath.Join(tmp, "scenarios.yaml")
	if err := os.WriteFile(scenarioPath, []byte(`scenarios:
  - name: greeting
    turns:
      - user_text: "hello world"
        assertions:
          - contains: "Ack: hello world"
  - name: skipped-by-filter
    turns:
      - user_text: "bye"
        assertions:
          - contains: "Ack: bye"
`), 0o600); err != nil {
		t.Fatalf("write scenario: %v", err)
	}
	reportsDir := filepath.Join(tmp, "saved")

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval", "run", "-s", "greeting", "--format", "table", "--save-reports", reportsDir, scenarioPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval run: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "1/1 passed") {
		t.Fatalf("expected 1/1 passed table summary, got: %s", out.String())
	}

	savedFile := filepath.Join(reportsDir, "greeting.report.json")
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval", "judge", "-s", "greeting", scenarioPath, savedFile})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval judge failed: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), `"passed":true`) {
		t.Fatalf("expected offline judge pass, got: %s", out.String())
	}

	// 5. eval suite manifest.yaml against live httptest server
	cfg, _ := LoadBotConfig("")
	handler, err := NewServeHandler(cfg)
	if err != nil {
		t.Fatalf("NewServeHandler: %v", err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	manifestPath := filepath.Join(tmp, "manifest.yaml")
	manifestYAML := "bots:\n  - name: echo-ws\n    url: " + wsURL + "\nscenarios:\n  - scenarios.yaml\n"
	if err := os.WriteFile(manifestPath, []byte(manifestYAML), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"eval", "suite", "-p", "echo-ws", "-s", "greeting", manifestPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval suite failed: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "echo-ws/greeting") || !strings.Contains(out.String(), "1/1 passed") {
		t.Fatalf("unexpected suite summary: %s", out.String())
	}
}

func TestServeHealthGraceAndDrainingReadiness(t *testing.T) {
	t.Setenv(EnvPipegoHome, t.TempDir())
	cfg, err := LoadBotConfig("")
	if err != nil {
		t.Fatalf("LoadBotConfig: %v", err)
	}
	health := worker.NewWorkerHealth(50*time.Millisecond, 0.8)
	handler, err := NewServeHandlerWithHealth(cfg, health)
	if err != nil {
		t.Fatalf("NewServeHandlerWithHealth: %v", err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Draining flips /readyz to 503 while /healthz stays 200.
	health.StartDraining()
	if r, err := http.Get(srv.URL + "/readyz"); err != nil || r.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz while draining: status=%v err=%v, want 503", r, err)
	} else {
		_ = r.Body.Close()
	}
	if r, err := http.Get(srv.URL + "/healthz"); err != nil || r.StatusCode != http.StatusOK {
		t.Fatalf("/healthz while draining: status=%v err=%v, want 200", r, err)
	} else {
		_ = r.Body.Close()
	}

	// Disconnected beyond grace period flips /healthz to 503.
	health.MarkDisconnected(time.Now().Add(-time.Second))
	if r, err := http.Get(srv.URL + "/healthz"); err != nil || r.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/healthz after grace expiry: status=%v err=%v, want 503", r, err)
	} else {
		_ = r.Body.Close()
	}
}

func TestServeStartEndpointWebRTCAndWebSocket(t *testing.T) {
	t.Setenv(EnvPipegoHome, t.TempDir())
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

	// 1. CORS preflight on OPTIONS /start returns 204.
	optReq, _ := http.NewRequest(http.MethodOptions, srv.URL+"/start", nil)
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS /start: %v", err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent || optResp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("OPTIONS /start = %d, cors=%q", optResp.StatusCode, optResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 2. POST /start for WebRTC returns sessionId, session-scoped webrtcUrl, and iceConfig.
	webrtcResp, err := http.Post(srv.URL+"/start", "application/json", strings.NewReader(`{"transport":"webrtc","enableDefaultIceServers":true}`))
	if err != nil {
		t.Fatalf("POST /start webrtc: %v", err)
	}
	defer func() { _ = webrtcResp.Body.Close() }()
	if webrtcResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /start webrtc status = %d, want 200", webrtcResp.StatusCode)
	}
	var startRTC startBotResponse
	if err := json.NewDecoder(webrtcResp.Body).Decode(&startRTC); err != nil {
		t.Fatalf("decode webrtc start response: %v", err)
	}
	if startRTC.SessionID == "" || !strings.HasSuffix(startRTC.WebRTCURL, "/sessions/"+startRTC.SessionID+"/api/offer") {
		t.Fatalf("unexpected webrtc start response: %+v", startRTC)
	}
	if startRTC.ICEConfig == nil || len(startRTC.ICEConfig.ICEServers) == 0 {
		t.Fatalf("expected default STUN iceConfig, got %+v", startRTC.ICEConfig)
	}

	// 3. Unknown sessionId on /sessions/{id}/api/offer returns 404.
	badOffer, err := http.Post(srv.URL+"/sessions/does-not-exist/api/offer", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST unknown session offer: %v", err)
	}
	_ = badOffer.Body.Close()
	if badOffer.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown session offer status = %d, want 404", badOffer.StatusCode)
	}

	// 4. POST /start for WebSocket returns both wsUrl and ws_url.
	wsResp, err := http.Post(srv.URL+"/start", "application/json", strings.NewReader(`{"transport":"websocket"}`))
	if err != nil {
		t.Fatalf("POST /start websocket: %v", err)
	}
	defer func() { _ = wsResp.Body.Close() }()
	if wsResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /start websocket status = %d, want 200", wsResp.StatusCode)
	}
	var startWS startBotResponse
	if err := json.NewDecoder(wsResp.Body).Decode(&startWS); err != nil {
		t.Fatalf("decode ws start response: %v", err)
	}
	if startWS.SessionID == "" || !strings.HasSuffix(startWS.WSURL, "/ws") || startWS.WSURL != startWS.WSURLAlt {
		t.Fatalf("unexpected ws start response: %+v", startWS)
	}

	// 5. With UploadsDir enabled, POST /start advertises fileUploadUrl and /sessions/{id}/files stores & serves files.
	cfg.UploadsDir = t.TempDir()
	upHandler, err := NewServeHandler(cfg)
	if err != nil {
		t.Fatalf("NewServeHandler with UploadsDir: %v", err)
	}
	upSrv := httptest.NewServer(upHandler)
	defer upSrv.Close()

	upStartResp, err := http.Post(upSrv.URL+"/start", "application/json", strings.NewReader(`{"transport":"webrtc"}`))
	if err != nil {
		t.Fatalf("POST /start uploads: %v", err)
	}
	var upStart startBotResponse
	_ = json.NewDecoder(upStartResp.Body).Decode(&upStart)
	_ = upStartResp.Body.Close()
	if upStart.FileUploadURL != "/sessions/"+upStart.SessionID+"/files" {
		t.Fatalf("unexpected fileUploadUrl: %q", upStart.FileUploadURL)
	}

	uploadReq, _ := http.NewRequest(http.MethodPost, upSrv.URL+upStart.FileUploadURL, strings.NewReader("sample-attachment"))
	uploadReq.Header.Set("Content-Type", "text/plain")
	uploadReq.Header.Set("X-Filename", "hello.txt")
	uploadRes, err := http.DefaultClient.Do(uploadReq)
	if err != nil {
		t.Fatalf("POST upload: %v", err)
	}
	defer func() { _ = uploadRes.Body.Close() }()
	if uploadRes.StatusCode != http.StatusCreated {
		t.Fatalf("POST upload status = %d, want 201", uploadRes.StatusCode)
	}
	var upMeta map[string]any
	_ = json.NewDecoder(uploadRes.Body).Decode(&upMeta)
	fileURL, _ := upMeta["url"].(string)
	if fileURL == "" {
		t.Fatalf("missing uploaded file url: %+v", upMeta)
	}
	getRes, err := http.Get(upSrv.URL + fileURL)
	if err != nil {
		t.Fatalf("GET uploaded file: %v", err)
	}
	defer func() { _ = getRes.Body.Close() }()
	if getRes.StatusCode != http.StatusOK {
		t.Fatalf("GET uploaded file status = %d, want 200", getRes.StatusCode)
	}
}
