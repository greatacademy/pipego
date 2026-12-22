package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/greatacademy/pipego/libs/rtvi"
)

// SmallWebRTCConfig configures a pure-Go WebRTC client speaking Pipecat/PipeGo's
// SmallWebRTC HTTP signaling (POST /api/offer + batched PATCH /api/offer Trickle ICE)
// with an RTVI DataChannel.
type SmallWebRTCConfig struct {
	EndpointURL         string
	RequestData         map[string]any
	ICEServers          []webrtc.ICEServer
	HTTPClient          *http.Client
	CandidateBatchDelay time.Duration // batches Trickle ICE PATCHes (default 200ms)
	OnRTVIMessage       func(msg rtvi.Message)
	OnAudioTrack        func(track *webrtc.TrackRemote)
}

// SmallWebRTCClient manages a Pion PeerConnection negotiated against a PipeGo
// or Pipecat SmallWebRTC server.
type SmallWebRTCClient struct {
	cfg  SmallWebRTCConfig
	pc   *webrtc.PeerConnection
	dc   *webrtc.DataChannel
	pcID string

	mu           sync.Mutex
	closed       bool
	pendingCands []webrtc.ICECandidateInit
	flushTimer   *time.Timer
}

// DialSmallWebRTC negotiates an SDP offer/answer with cfg.EndpointURL and
// automatically trickles local ICE candidates via PATCH /api/offer.
func DialSmallWebRTC(ctx context.Context, cfg SmallWebRTCConfig) (*SmallWebRTCClient, error) {
	if cfg.EndpointURL == "" {
		return nil, errors.New("SmallWebRTCConfig.EndpointURL is required")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	if cfg.CandidateBatchDelay <= 0 {
		cfg.CandidateBatchDelay = 200 * time.Millisecond
	}

	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: cfg.ICEServers,
	})
	if err != nil {
		return nil, fmt.Errorf("create peer connection: %w", err)
	}
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("add audio transceiver: %w", err)
	}
	dc, err := pc.CreateDataChannel("rtvi", nil)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("create rtvi datachannel: %w", err)
	}

	c := &SmallWebRTCClient{
		cfg: cfg,
		pc:  pc,
		dc:  dc,
	}

	dc.OnMessage(func(m webrtc.DataChannelMessage) {
		if cfg.OnRTVIMessage == nil {
			return
		}
		var msg rtvi.Message
		if json.Unmarshal(m.Data, &msg) == nil {
			cfg.OnRTVIMessage(msg)
		}
	})
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if cfg.OnAudioTrack != nil && track.Kind() == webrtc.RTPCodecTypeAudio {
			cfg.OnAudioTrack(track)
		}
	})

	pc.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil {
			return
		}
		init := cand.ToJSON()
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		c.pendingCands = append(c.pendingCands, init)
		if c.pcID != "" && c.flushTimer == nil {
			c.flushTimer = time.AfterFunc(c.cfg.CandidateBatchDelay, c.flushCandidates)
		}
		c.mu.Unlock()
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("create sdp offer: %w", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("set local description: %w", err)
	}

	reqBody, err := json.Marshal(map[string]any{
		"sdp":          offer.SDP,
		"type":         offer.Type.String(),
		"request_data": cfg.RequestData,
	})
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.EndpointURL, bytes.NewReader(reqBody))
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("post %s: %w", cfg.EndpointURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = pc.Close()
		return nil, fmt.Errorf("%w (%d): %s", ErrOfferRefused, resp.StatusCode, string(body))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = pc.Close()
		return nil, fmt.Errorf("offer rejected (%d): %s", resp.StatusCode, string(body))
	}

	var ans struct {
		PCID string         `json:"pc_id"`
		SDP  string         `json:"sdp"`
		Type webrtc.SDPType `json:"type"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ans); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("decode offer answer: %w", err)
	}
	if ans.Type == webrtc.SDPTypeUnknown {
		ans.Type = webrtc.SDPTypeAnswer
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: ans.Type,
		SDP:  ans.SDP,
	}); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("set remote description: %w", err)
	}

	c.mu.Lock()
	c.pcID = ans.PCID
	queued := append([]webrtc.ICECandidateInit(nil), c.pendingCands...)
	c.pendingCands = c.pendingCands[:0]
	c.mu.Unlock()

	if len(queued) > 0 && ans.PCID != "" {
		_ = c.patchCandidates(ctx, ans.PCID, queued)
	}
	return c, nil
}

func (c *SmallWebRTCClient) flushCandidates() {
	c.mu.Lock()
	c.flushTimer = nil
	if c.closed || c.pcID == "" || len(c.pendingCands) == 0 {
		c.mu.Unlock()
		return
	}
	id := c.pcID
	batch := append([]webrtc.ICECandidateInit(nil), c.pendingCands...)
	c.pendingCands = c.pendingCands[:0]
	c.mu.Unlock()
	_ = c.patchCandidates(context.Background(), id, batch)
}

// PCID returns the server-assigned peer connection session identifier.
func (c *SmallWebRTCClient) PCID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pcID
}

// SendRTVI sends a JSON RTVI message over the WebRTC data channel.
func (c *SmallWebRTCClient) SendRTVI(msg rtvi.Message) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return c.dc.SendText(string(raw))
}

// Close stops any pending ICE batch timer and closes the PeerConnection.
func (c *SmallWebRTCClient) Close() error {
	c.mu.Lock()
	c.closed = true
	if c.flushTimer != nil {
		c.flushTimer.Stop()
		c.flushTimer = nil
	}
	c.pendingCands = nil
	c.mu.Unlock()
	return c.pc.Close()
}

func (c *SmallWebRTCClient) patchCandidates(ctx context.Context, pcID string, cands []webrtc.ICECandidateInit) error {
	type wireCand struct {
		Candidate     string  `json:"candidate"`
		SDPMid        *string `json:"sdp_mid,omitempty"`
		SDPMLineIndex *uint16 `json:"sdp_mline_index,omitempty"`
	}
	wire := make([]wireCand, 0, len(cands))
	for _, cd := range cands {
		wire = append(wire, wireCand{
			Candidate:     cd.Candidate,
			SDPMid:        cd.SDPMid,
			SDPMLineIndex: cd.SDPMLineIndex,
		})
	}
	payload, err := json.Marshal(map[string]any{
		"pc_id":      pcID,
		"candidates": wire,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.cfg.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}
