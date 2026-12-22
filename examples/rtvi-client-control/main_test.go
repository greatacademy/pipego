package main

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestPTTGateAndRTVIClientControlExample(t *testing.T) {
	// 1. Verify PTTGate drops transcriptions while idle and forwards while active.
	ptt := newPTTGateProcessor()
	resIdle, err := pipeline.RunTest(t.Context(), []pipeline.Processor{ptt},
		frames.NewTranscriptionFrame("dropped while idle", "u1", "en"),
	)
	if err != nil {
		t.Fatalf("RunTest idle: %v", err)
	}
	for _, f := range resIdle.Downstream {
		if _, ok := f.(*frames.TranscriptionFrame); ok {
			t.Fatalf("transcription leaked while PTT was inactive")
		}
	}

	ptt.SetActive(true)
	resActive, err := pipeline.RunTest(t.Context(), []pipeline.Processor{ptt},
		frames.NewTranscriptionFrame("check battery", "u1", "en"),
	)
	if err != nil {
		t.Fatalf("RunTest active: %v", err)
	}
	var passed bool
	for _, f := range resActive.Downstream {
		if tf, ok := f.(*frames.TranscriptionFrame); ok && tf.Text == "check battery" {
			passed = true
		}
	}
	if !passed {
		t.Fatalf("expected transcription to pass when PTT active")
	}

	// 2. Live WebSocket RTVI handshake + PTT toggle + client-tool-result round-trip.
	srv := httptest.NewServer(newRTVIClientControlHandler())
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	conn, _, err := ws.Dial(t.Context(), wsURL, nil)
	if err != nil {
		t.Fatalf("ws.Dial: %v", err)
	}
	defer func() { _ = conn.Close(ws.StatusNormalClosure, "done") }()

	send := func(msg map[string]any) {
		b, _ := json.Marshal(msg)
		if err := conn.Write(t.Context(), ws.MessageText, b); err != nil {
			t.Fatalf("ws write: %v", err)
		}
	}

	send(map[string]any{"label": "rtvi-ai", "type": "client-ready", "id": "1"})
	_, readyMsg, err := conn.Read(t.Context())
	if err != nil || !strings.Contains(string(readyMsg), "bot-ready") {
		t.Fatalf("expected bot-ready, got %q (err=%v)", readyMsg, err)
	}

	send(map[string]any{
		"label": "rtvi-ai",
		"type":  "client-message",
		"id":    "2",
		"data":  map[string]any{"t": "ptt-start", "d": map[string]any{}},
	})
	_, pttAck, err := conn.Read(t.Context())
	if err != nil || !strings.Contains(string(pttAck), "active") {
		t.Fatalf("expected ptt-start ack, got %q (err=%v)", pttAck, err)
	}

	send(map[string]any{
		"label": "rtvi-ai",
		"type":  "client-message",
		"id":    "3",
		"data":  map[string]any{"t": "client-tool-result", "d": map[string]any{"battery_pct": 87}},
	})
	// Read until we see the server-response accepting the client tool result.
	sawAccepted := false
	for range 6 {
		_, msg, rerr := conn.Read(t.Context())
		if rerr != nil {
			t.Fatalf("ws read: %v", rerr)
		}
		if strings.Contains(string(msg), "accepted") {
			sawAccepted = true
			break
		}
	}
	if !sawAccepted {
		t.Fatalf("expected server-response acknowledging client-tool-result")
	}
}
