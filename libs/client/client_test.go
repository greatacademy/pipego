package client_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/pion/webrtc/v4"

	"github.com/greatacademy/pipego/libs/client"
	"github.com/greatacademy/pipego/libs/rtvi"
)

func newMockRTVIWSServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(ws.StatusNormalClosure, "done") }()

		writeJSON := func(m rtvi.Message) {
			b, _ := json.Marshal(m)
			_ = conn.Write(r.Context(), ws.MessageText, b)
		}

		for {
			typ, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if typ == ws.MessageBinary {
				// Echo binary PCM audio back to caller.
				_ = conn.Write(r.Context(), ws.MessageBinary, data)
				continue
			}
			var msg rtvi.Message
			if err := json.Unmarshal(data, &msg); err != nil {
				continue
			}
			switch msg.Type {
			case "client-ready":
				writeJSON(rtvi.Message{
					Label: "rtvi-ai",
					Type:  "bot-ready",
					ID:    msg.ID,
					Data:  map[string]any{"version": "1.1.0"},
				})
			case "send-text":
				m, _ := msg.Data.(map[string]any)
				txt, _ := m["content"].(string)
				writeJSON(rtvi.Message{
					Label: "rtvi-ai",
					Type:  "bot-llm-text",
					Data:  map[string]any{"text": "Echo: " + txt},
				})
				writeJSON(rtvi.Message{
					Label: "rtvi-ai",
					Type:  "bot-llm-stopped",
				})
			case "client-message":
				writeJSON(rtvi.Message{
					Label: "rtvi-ai",
					Type:  "server-response",
					ID:    msg.ID,
					Data:  map[string]any{"ok": true, "echo": msg.Data},
				})
			case "disconnect-bot":
				return
			}
		}
	}))
}

func TestRTVIClientHandshakeTextAudioAndRPC(t *testing.T) {
	srv := newMockRTVIWSServer(t)
	defer srv.Close()

	var mu sync.Mutex
	var botTexts []string
	var audioBytes int
	textCh := make(chan string, 2)
	audioCh := make(chan int, 2)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	c, err := client.DialRTVI(t.Context(), wsURL, client.RTVIConfig{
		OnBotText: func(text string) {
			mu.Lock()
			botTexts = append(botTexts, text)
			mu.Unlock()
			textCh <- text
		},
		OnBotAudio: func(pcm []byte) {
			mu.Lock()
			audioBytes += len(pcm)
			mu.Unlock()
			audioCh <- len(pcm)
		},
	})
	if err != nil {
		t.Fatalf("DialRTVI: %v", err)
	}
	defer func() { _ = c.Disconnect(t.Context()) }()

	if c.BotVersion() != "1.1.0" {
		t.Fatalf("BotVersion = %q, want 1.1.0", c.BotVersion())
	}

	// SendText -> bot-llm-text callback
	if err := c.SendText(t.Context(), "hello client"); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	select {
	case got := <-textCh:
		if got != "Echo: hello client" {
			t.Fatalf("OnBotText = %q, want 'Echo: hello client'", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out awaiting bot text")
	}

	// SendAudio -> binary audio echo
	if err := c.SendAudio(t.Context(), make([]byte, 640)); err != nil {
		t.Fatalf("SendAudio: %v", err)
	}
	select {
	case n := <-audioCh:
		if n != 640 {
			t.Fatalf("OnBotAudio len = %d, want 640", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out awaiting bot audio")
	}

	// SendClientMessage -> correlated server-response
	resp, err := c.SendClientMessage(t.Context(), "ping", map[string]any{"n": 7})
	if err != nil {
		t.Fatalf("SendClientMessage: %v", err)
	}
	if resp.Type != "server-response" {
		t.Fatalf("unexpected response type: %+v", resp)
	}
}

func TestRunLoadTestConcurrentSessions(t *testing.T) {
	srv := newMockRTVIWSServer(t)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	summary, err := client.RunLoadTest(t.Context(), client.LoadTestConfig{
		URL:         wsURL,
		Concurrency: 8,
		Prompts:     []string{"turn one", "turn two"},
		TurnTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("RunLoadTest: %v", err)
	}
	if summary.Succeeded != 8 || summary.Failed != 0 {
		t.Fatalf("load test failures: succeeded=%d failed=%d errs=%v", summary.Succeeded, summary.Failed, summary.Errors)
	}
	if summary.TTFTP50 <= 0 || summary.ConnectP50 <= 0 {
		t.Fatalf("expected positive latency metrics: %+v", summary)
	}
}

func TestSmallWebRTCClientSignalingOfferAndPatch(t *testing.T) {
	var serverPC *webrtc.PeerConnection
	var patchCount int
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			var req struct {
				SDP  string         `json:"sdp"`
				Type webrtc.SDPType `json:"type"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			serverPC = pc
			mu.Unlock()
			_ = pc.SetRemoteDescription(webrtc.SessionDescription{Type: req.Type, SDP: req.SDP})
			ans, err := pc.CreateAnswer(nil)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_ = pc.SetLocalDescription(ans)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pc_id": "pc-test-1",
				"sdp":   ans.SDP,
				"type":  ans.Type,
			})
		case http.MethodPatch:
			mu.Lock()
			patchCount++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}
	}))
	defer srv.Close()
	defer func() {
		mu.Lock()
		pc := serverPC
		mu.Unlock()
		if pc != nil {
			_ = pc.Close()
		}
	}()

	c, err := client.DialSmallWebRTC(t.Context(), client.SmallWebRTCConfig{
		EndpointURL: srv.URL + "/api/offer",
		RequestData: map[string]any{"room": "r1"},
	})
	if err != nil {
		t.Fatalf("DialSmallWebRTC: %v", err)
	}
	defer func() { _ = c.Close() }()

	if c.PCID() != "pc-test-1" {
		t.Fatalf("PCID = %q, want pc-test-1", c.PCID())
	}
}

func TestSmallWebRTC4xxOfferRefusedAndHeldBackoff(t *testing.T) {
	// 4xx signaling error wraps ErrOfferRefused so callers never retry invalid offers.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()

	_, err := client.DialSmallWebRTC(t.Context(), client.SmallWebRTCConfig{EndpointURL: srv.URL})
	if !errors.Is(err, client.ErrOfferRefused) {
		t.Fatalf("expected ErrOfferRefused on 401, got %v", err)
	}

	// HeldBackoff: flapping disconnects (<1s) escalate; stable session (>=1s) resets backoff.
	b := client.NewHeldBackoff(100*time.Millisecond, 1*time.Second, time.Second)
	t0 := time.Unix(1000, 0)

	b.MarkConnected(t0)
	if d := b.OnDisconnect(t0.Add(200 * time.Millisecond)); d != 100*time.Millisecond {
		t.Fatalf("1st flap delay = %v, want 100ms", d)
	}
	b.MarkConnected(t0.Add(300 * time.Millisecond))
	if d := b.OnDisconnect(t0.Add(500 * time.Millisecond)); d != 200*time.Millisecond {
		t.Fatalf("2nd flap delay = %v, want 200ms (must escalate)", d)
	}
	b.MarkConnected(t0.Add(700 * time.Millisecond))
	if d := b.OnDisconnect(t0.Add(2 * time.Second)); d != 100*time.Millisecond {
		t.Fatalf("post-stable disconnect delay = %v, want reset 100ms", d)
	}
}
