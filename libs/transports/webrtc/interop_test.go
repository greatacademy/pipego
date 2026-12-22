package webrtc_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pion/webrtc/v4"

	pipewebrtc "github.com/greatacademy/pipego/libs/transports/webrtc"
)

func TestSmallWebRTCPipecatJSInteropCORSAndCamelCase(t *testing.T) {
	h := pipewebrtc.NewRequestHandler(pipewebrtc.Config{}, nil)
	defer func() { _ = h.CloseAll() }()

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	// 1. Browser CORS preflight OPTIONS /api/offer returns 204 with CORS headers.
	optRec := httptest.NewRecorder()
	hReq := httptest.NewRequest(http.MethodOptions, "/api/offer", nil)
	hReq.Header.Set("Origin", "http://localhost:5173")
	mux.ServeHTTP(optRec, hReq)
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS /api/offer = %d, want 204", optRec.Code)
	}
	if optRec.Header().Get("Access-Control-Allow-Origin") != "*" ||
		!strings.Contains(optRec.Header().Get("Access-Control-Allow-Methods"), "PATCH") {
		t.Fatalf("missing CORS headers: %+v", optRec.Header())
	}

	// 2. OfferRequest accepts camelCase requestData (as emitted by @pipecat-ai/small-webrtc-transport).
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("NewPeerConnection: %v", err)
	}
	defer func() { _ = pc.Close() }()
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio); err != nil {
		t.Fatalf("AddTransceiver: %v", err)
	}
	if _, err := pc.CreateDataChannel("rtvi", nil); err != nil {
		t.Fatalf("CreateDataChannel: %v", err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}

	offerPayload, _ := json.Marshal(map[string]any{
		"sdp":         offer.SDP,
		"type":        "offer",
		"requestData": map[string]any{"user_id": "u-js"},
	})
	offerRec := httptest.NewRecorder()
	mux.ServeHTTP(offerRec, httptest.NewRequest(http.MethodPost, "/api/offer", bytes.NewReader(offerPayload)))
	if offerRec.Code != http.StatusOK {
		t.Fatalf("POST /api/offer = %d: %s", offerRec.Code, offerRec.Body.String())
	}
	if offerRec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("POST /api/offer missing CORS Allow-Origin header")
	}
	var ans struct {
		PCID string `json:"pc_id"`
		SDP  string `json:"sdp"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(offerRec.Body.Bytes(), &ans); err != nil || ans.PCID == "" || ans.Type != "answer" || ans.SDP == "" {
		t.Fatalf("unexpected SmallWebRTC answer JSON: %s", offerRec.Body.String())
	}

	// 3. PATCH /api/offer accepts camelCase sdpMid/sdpMLineIndex with empty candidate gracefully.
	patchPayload, _ := json.Marshal(map[string]any{
		"pc_id": ans.PCID,
		"candidates": []map[string]any{
			{"candidate": "", "sdpMid": "0", "sdpMLineIndex": 0},
		},
	})
	patchRec := httptest.NewRecorder()
	mux.ServeHTTP(patchRec, httptest.NewRequest(http.MethodPatch, "/api/offer", bytes.NewReader(patchPayload)))
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH /api/offer = %d: %s", patchRec.Code, patchRec.Body.String())
	}
}

func TestSmallWebRTCDataChannelPingAndTrackStatus(t *testing.T) {
	var gotIdx int
	var gotEnabled bool
	var trackCalled bool

	tr, err := pipewebrtc.NewTransport(pipewebrtc.Config{
		OnTrackStatus: func(idx int, enabled bool) {
			trackCalled = true
			gotIdx = idx
			gotEnabled = enabled
		},
	})
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	defer func() { _ = tr.Close() }()

	// Keep-alive ping should be absorbed cleanly (not pushed as RTVI JSON).
	tr.HandleDataChannelPayload(true, []byte("ping: 1700000000"))

	// In-band signalling trackStatus invokes OnTrackStatus callback.
	tr.HandleDataChannelPayload(true, []byte(`{"type":"signalling","message":{"type":"trackStatus","receiver_index":1,"enabled":true}}`))
	if !trackCalled || gotIdx != 1 || !gotEnabled {
		t.Fatalf("expected OnTrackStatus(1, true), got called=%v idx=%d enabled=%v", trackCalled, gotIdx, gotEnabled)
	}
}
