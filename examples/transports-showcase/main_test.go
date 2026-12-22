package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ws "github.com/coder/websocket"

	webrtctransport "github.com/greatacademy/pipego/libs/transports/webrtc"
)

func TestTransportsShowcaseExample(t *testing.T) {
	srv := httptest.NewServer(newMultiTransportHandler())
	defer srv.Close()

	// 1. SmallWebRTC built-in test UI is served.
	resp, err := http.Get(srv.URL + "/webrtc-ui")
	if err != nil {
		t.Fatalf("GET /webrtc-ui: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/webrtc-ui status = %d, want 200", resp.StatusCode)
	}

	// 2. Opus RED + playout-delay encoding helpers work for WebRTC media.
	if _, err := webrtctransport.EncodePlayoutDelay(webrtctransport.PlayoutDelay{MinMs: 20, MaxMs: 120}); err != nil {
		t.Fatalf("EncodePlayoutDelay: %v", err)
	}

	// 3. SIP G.722 transport binds an ephemeral RTP socket cleanly.
	sipTr, err := startSIPShowcase()
	if err != nil {
		t.Fatalf("startSIPShowcase: %v", err)
	}
	if sipTr.LocalRTPAddr() == nil {
		t.Fatalf("expected non-nil SIP local RTP addr")
	}
	_ = sipTr.Close()

	// 4. WebSocket RTVI round-trip on /ws.
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	conn, _, err := ws.Dial(t.Context(), wsURL, nil)
	if err != nil {
		t.Fatalf("ws.Dial: %v", err)
	}
	defer func() { _ = conn.Close(ws.StatusNormalClosure, "done") }()

	clientReady, _ := json.Marshal(map[string]any{"label": "rtvi-ai", "type": "client-ready", "id": "1"})
	if err := conn.Write(t.Context(), ws.MessageText, clientReady); err != nil {
		t.Fatalf("write client-ready: %v", err)
	}
	_, msg, err := conn.Read(t.Context())
	if err != nil {
		t.Fatalf("read bot-ready: %v", err)
	}
	if !strings.Contains(string(msg), "bot-ready") {
		t.Fatalf("expected bot-ready over /ws, got %s", msg)
	}
}
