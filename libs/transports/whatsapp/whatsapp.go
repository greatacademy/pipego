package whatsapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	pionwebrtc "github.com/pion/webrtc/v4"

	pipewebrtc "github.com/greatacademy/pipego/libs/transports/webrtc"
)

const defaultGraphBaseURL = "https://graph.facebook.com/v21.0"

// CallEvent represents an inbound WhatsApp Business Calling webhook call notification.
type CallEvent struct {
	CallID    string
	From      string
	To        string
	Event     string // "connect", "terminate"
	Direction string
	SDPType   string
	SDP       string
}

// Config configures the WhatsApp Business Calling webhook handler and Graph API client.
type Config struct {
	PhoneNumberID string
	AccessToken   string
	VerifyToken   string
	AppSecret     string
	GraphBaseURL  string
	HTTPClient    *http.Client
	WebRTCConfig  pipewebrtc.Config
	OnCall        func(ctx context.Context, ev CallEvent, tr *pipewebrtc.Transport)
}

// Client manages WhatsApp Business Calling Graph API actions (pre_accept, accept, reject, terminate, dial)
// and serves Meta's webhook verification + inbound call SDP negotiation endpoints.
type Client struct {
	cfg Config
}

// NewClient constructs a WhatsApp Business Calling Client.
func NewClient(cfg Config) *Client {
	if strings.TrimSpace(cfg.GraphBaseURL) == "" {
		cfg.GraphBaseURL = defaultGraphBaseURL
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{cfg: cfg}
}

// VerifySignature checks Meta's X-Hub-Signature-256 HMAC-SHA256 header when AppSecret is set.
func (c *Client) VerifySignature(body []byte, signatureHeader string) bool {
	if c.cfg.AppSecret == "" {
		return true
	}
	const prefix = "sha256="
	if !strings.HasPrefix(signatureHeader, prefix) {
		return false
	}
	got, err := hex.DecodeString(strings.TrimPrefix(signatureHeader, prefix))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(c.cfg.AppSecret))
	_, _ = mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

// CallAction sends a Graph API call control command ("pre_accept", "accept", "reject", "terminate") to /{phone_number_id}/calls.
func (c *Client) CallAction(ctx context.Context, callID, action, answerSDP string) error {
	payload := map[string]any{
		"messaging_product": "whatsapp",
		"call_id":           callID,
		"action":            action,
	}
	if answerSDP != "" {
		payload["session"] = map[string]string{
			"sdp_type": "answer",
			"sdp":      answerSDP,
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal whatsapp call action: %w", err)
	}
	endpoint := strings.TrimRight(c.cfg.GraphBaseURL, "/") + "/" + c.cfg.PhoneNumberID + "/calls"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build whatsapp call action request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.AccessToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("whatsapp call action %s: %w", action, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("whatsapp call action %s status %d: %s", action, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	return nil
}

// WebhookHandler returns an http.Handler handling GET challenge verification and POST call notifications.
func (c *Client) WebhookHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			mode := r.URL.Query().Get("hub.mode")
			tok := r.URL.Query().Get("hub.verify_token")
			challenge := r.URL.Query().Get("hub.challenge")
			if mode == "subscribe" && c.cfg.VerifyToken != "" && tok == c.cfg.VerifyToken {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(challenge))
				return
			}
			http.Error(w, "forbidden", http.StatusForbidden)
		case http.MethodPost:
			body, err := io.ReadAll(io.LimitReader(r.Body, 2*1024*1024))
			if err != nil {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if !c.VerifySignature(body, r.Header.Get("X-Hub-Signature-256")) {
				http.Error(w, "invalid signature", http.StatusUnauthorized)
				return
			}
			events, err := ParseWebhookEvents(body)
			if err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			for _, ev := range events {
				if ev.Event == "connect" && ev.SDP != "" {
					tr, err := pipewebrtc.NewTransport(c.cfg.WebRTCConfig)
					if err != nil {
						continue
					}
					ans, err := tr.HandleOffer(r.Context(), pionwebrtc.SessionDescription{
						Type: pionwebrtc.SDPTypeOffer,
						SDP:  ev.SDP,
					})
					if err != nil {
						_ = tr.Close()
						continue
					}
					_ = c.CallAction(r.Context(), ev.CallID, "accept", ans.SDP)
					if c.cfg.OnCall != nil {
						c.cfg.OnCall(r.Context(), ev, tr)
					}
				}
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

type webhookRoot struct {
	Entry []struct {
		Changes []struct {
			Value struct {
				Calls []struct {
					ID        string `json:"id"`
					From      string `json:"from"`
					To        string `json:"to"`
					Event     string `json:"event"`
					Direction string `json:"direction"`
					Session   struct {
						SDPType string `json:"sdp_type"`
						SDP     string `json:"sdp"`
					} `json:"session"`
				} `json:"calls"`
			} `json:"value"`
		} `json:"changes"`
	} `json:"entry"`
}

// ParseWebhookEvents extracts all WhatsApp Calling events from a Meta webhook JSON payload.
func ParseWebhookEvents(body []byte) ([]CallEvent, error) {
	var root webhookRoot
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, fmt.Errorf("parse whatsapp webhook: %w", err)
	}
	var out []CallEvent
	for _, entry := range root.Entry {
		for _, ch := range entry.Changes {
			for _, call := range ch.Value.Calls {
				out = append(out, CallEvent{
					CallID:    call.ID,
					From:      call.From,
					To:        call.To,
					Event:     call.Event,
					Direction: call.Direction,
					SDPType:   call.Session.SDPType,
					SDP:       call.Session.SDP,
				})
			}
		}
	}
	return out, nil
}
