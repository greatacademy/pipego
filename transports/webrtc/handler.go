package webrtc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/pion/webrtc/v4"
)

// SessionHandler is invoked whenever RequestHandler establishes a new WebRTC Transport.
// The callback typically builds and runs a Pipego Pipeline bound to tr.Input() and tr.Output().
type SessionHandler func(ctx context.Context, pcID string, tr *Transport)

// OfferRequest is the JSON request body sent to POST /api/offer (compatible with Pipecat's SmallWebRTC).
// Both snake_case (request_data) and camelCase (requestData) are accepted for @pipecat-ai/small-webrtc-transport interop.
type OfferRequest struct {
	PCID             string         `json:"pc_id,omitempty"`
	SDP              string         `json:"sdp"`
	Type             webrtc.SDPType `json:"type"`
	RestartPC        bool           `json:"restart_pc,omitempty"`
	RequestData      map[string]any `json:"request_data,omitempty"`
	RequestDataCamel map[string]any `json:"requestData,omitempty"`
}

// EffectiveRequestData returns RequestData, falling back to camelCase RequestDataCamel.
func (r OfferRequest) EffectiveRequestData() map[string]any {
	if len(r.RequestData) > 0 {
		return r.RequestData
	}
	return r.RequestDataCamel
}

// OfferResponse is the JSON response returned from POST /api/offer.
type OfferResponse struct {
	PCID string         `json:"pc_id"`
	SDP  string         `json:"sdp"`
	Type webrtc.SDPType `json:"type"`
}

// PatchCandidate is a single Trickle ICE candidate inside a PATCH /api/offer payload.
// Accepts both snake_case (sdp_mid, sdp_mline_index) and camelCase (sdpMid, sdpMLineIndex).
type PatchCandidate struct {
	Candidate          string  `json:"candidate"`
	SDPMid             *string `json:"sdp_mid,omitempty"`
	SDPMidCamel        *string `json:"sdpMid,omitempty"`
	SDPMLineIndex      *uint16 `json:"sdp_mline_index,omitempty"`
	SDPMLineIndexCamel *uint16 `json:"sdpMLineIndex,omitempty"`
}

// PatchRequest is the JSON body sent to PATCH /api/offer for Trickle ICE negotiation.
type PatchRequest struct {
	PCID       string           `json:"pc_id"`
	Candidates []PatchCandidate `json:"candidates"`
}

// RequestHandler manages concurrent WebRTC peer sessions, handling initial SDP offers
// (POST /api/offer), Trickle ICE candidate patches (PATCH /api/offer), automatic cleanup
// on peer disconnect, and an optional built-in WebRTC debug page (GET /).
// Mirrors Pipecat's SmallWebRTCRequestHandler.
type RequestHandler struct {
	baseCfg   Config
	onSession SessionHandler

	mu       sync.Mutex
	sessions map[string]*Transport
	seq      atomic.Uint64
}

// NewRequestHandler creates a multi-session WebRTC RequestHandler.
func NewRequestHandler(baseCfg Config, onSession SessionHandler) *RequestHandler {
	return &RequestHandler{
		baseCfg:   baseCfg,
		onSession: onSession,
		sessions:  make(map[string]*Transport),
	}
}

// ActiveSessions returns the number of currently active PeerConnection sessions.
func (h *RequestHandler) ActiveSessions() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sessions)
}

// CloseAll closes all active WebRTC sessions managed by h.
func (h *RequestHandler) CloseAll() error {
	h.mu.Lock()
	all := make([]*Transport, 0, len(h.sessions))
	for id, tr := range h.sessions {
		all = append(all, tr)
		delete(h.sessions, id)
	}
	h.mu.Unlock()

	var firstErr error
	for _, tr := range all {
		if err := tr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// HandleOffer processes an OfferRequest, creating or restarting the session for PCID.
func (h *RequestHandler) HandleOffer(ctx context.Context, req OfferRequest) (OfferResponse, error) {
	pcID := req.PCID
	if pcID == "" {
		pcID = fmt.Sprintf("pc-%d", h.seq.Add(1))
	}

	if req.RestartPC {
		h.mu.Lock()
		old := h.sessions[pcID]
		delete(h.sessions, pcID)
		h.mu.Unlock()
		if old != nil {
			_ = old.Close()
		}
	}

	h.mu.Lock()
	tr, exists := h.sessions[pcID]
	h.mu.Unlock()

	if !exists {
		cfg := h.baseCfg
		userHook := cfg.OnConnectionStateChange
		cfg.OnConnectionStateChange = func(state webrtc.PeerConnectionState) {
			if userHook != nil {
				userHook(state)
			}
			switch state {
			case webrtc.PeerConnectionStateClosed, webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateDisconnected:
				h.mu.Lock()
				cur, ok := h.sessions[pcID]
				if ok {
					delete(h.sessions, pcID)
				}
				h.mu.Unlock()
				if cur != nil && state != webrtc.PeerConnectionStateClosed {
					_ = cur.Close()
				}
			case webrtc.PeerConnectionStateUnknown, webrtc.PeerConnectionStateNew, webrtc.PeerConnectionStateConnecting, webrtc.PeerConnectionStateConnected:
			}
		}
		var err error
		tr, err = NewTransport(cfg)
		if err != nil {
			return OfferResponse{}, err
		}
		h.mu.Lock()
		h.sessions[pcID] = tr
		h.mu.Unlock()

		if h.onSession != nil {
			go h.onSession(context.Background(), pcID, tr)
		}
	}

	sdpType := req.Type
	if sdpType == webrtc.SDPTypeUnknown {
		sdpType = webrtc.SDPTypeOffer
	}
	ans, err := tr.HandleOffer(ctx, webrtc.SessionDescription{
		Type: sdpType,
		SDP:  req.SDP,
	})
	if err != nil {
		return OfferResponse{}, err
	}
	return OfferResponse{
		PCID: pcID,
		SDP:  ans.SDP,
		Type: ans.Type,
	}, nil
}

// HandlePatch applies Trickle ICE candidates to an existing session identified by req.PCID.
func (h *RequestHandler) HandlePatch(req PatchRequest) error {
	h.mu.Lock()
	tr, ok := h.sessions[req.PCID]
	h.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown webrtc session pc_id %q", req.PCID)
	}
	for _, c := range req.Candidates {
		if c.Candidate == "" {
			continue
		}
		mid := c.SDPMid
		if mid == nil {
			mid = c.SDPMidCamel
		}
		mline := c.SDPMLineIndex
		if mline == nil {
			mline = c.SDPMLineIndexCamel
		}
		if err := tr.AddICECandidate(webrtc.ICECandidateInit{
			Candidate:     c.Candidate,
			SDPMid:        mid,
			SDPMLineIndex: mline,
		}); err != nil {
			return err
		}
	}
	return nil
}

func setCORSHeaders(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
}

// RegisterRoutes mounts POST /api/offer, PATCH /api/offer, OPTIONS /api/offer (CORS),
// and GET /webrtc-ui on mux.
func (h *RequestHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("OPTIONS /api/offer", func(w http.ResponseWriter, _ *http.Request) {
		setCORSHeaders(w)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/offer", h.ServeOffer)
	mux.HandleFunc("PATCH /api/offer", h.ServePatch)
	mux.HandleFunc("GET /webrtc-ui", ServeDebugUI)
}

// ServeOffer handles HTTP POST /api/offer.
func (h *RequestHandler) ServeOffer(w http.ResponseWriter, r *http.Request) {
	setCORSHeaders(w)
	var req OfferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid offer JSON", http.StatusBadRequest)
		return
	}
	resp, err := h.HandleOffer(r.Context(), req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// ServePatch handles HTTP PATCH /api/offer for Trickle ICE candidates.
func (h *RequestHandler) ServePatch(w http.ResponseWriter, r *http.Request) {
	setCORSHeaders(w)
	var req PatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid patch JSON", http.StatusBadRequest)
		return
	}
	if err := h.HandlePatch(req); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// ServeDebugUI serves a lightweight built-in WebRTC + RTVI developer playground page.
func ServeDebugUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(debugHTML))
}

const debugHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Pipego WebRTC Playground</title></head>
<body>
<h2>Pipego WebRTC + RTVI Playground</h2>
<button id="btn">Connect</button> <span id="st">idle</span>
<audio id="aud" autoplay></audio>
<pre id="log"></pre>
<script>
let pc, pcId = "";
const log = (m) => document.getElementById("log").textContent += m + "\n";
document.getElementById("btn").onclick = async () => {
  pc = new RTCPeerConnection();
  const dc = pc.createDataChannel("rtvi");
  dc.onopen = () => dc.send(JSON.stringify({label:"rtvi-ai",type:"client-ready"}));
  dc.onmessage = (e) => log("RTVI: " + e.data);
  pc.ontrack = (e) => { document.getElementById("aud").srcObject = e.streams[0]; };
  pc.onicecandidate = async (e) => {
    if (e.candidate && pcId) {
      await fetch("/api/offer", {method:"PATCH", headers:{"Content-Type":"application/json"},
        body: JSON.stringify({pc_id: pcId, candidates:[{candidate: e.candidate.candidate, sdp_mid: e.candidate.sdpMid, sdp_mline_index: e.candidate.sdpMLineIndex}]})});
    }
  };
  const stream = await navigator.mediaDevices.getUserMedia({audio:true});
  stream.getTracks().forEach(t => pc.addTrack(t, stream));
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  const res = await fetch("/api/offer", {method:"POST", headers:{"Content-Type":"application/json"}, body: JSON.stringify({sdp: offer.sdp, type: offer.type})}).then(r => r.json());
  pcId = res.pc_id;
  await pc.setRemoteDescription({type: res.type, sdp: res.sdp});
  document.getElementById("st").textContent = "connected (" + pcId + ")";
};
</script></body></html>`
