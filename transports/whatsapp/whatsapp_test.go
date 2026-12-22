package whatsapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWhatsAppWebhookVerifySignatureAndGraphCallAction(t *testing.T) {
	var actionPath string
	client := NewClient(Config{
		PhoneNumberID: "100200300",
		AccessToken:   "wa_tok",
		VerifyToken:   "my_verify_tok",
		AppSecret:     "top_secret",
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				actionPath = r.URL.Path
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"success":true}`)),
					Header:     make(http.Header),
				}, nil
			}),
		},
	})

	// 1. Challenge verification
	req := httptest.NewRequest(http.MethodGet, "/webhook?hub.mode=subscribe&hub.verify_token=my_verify_tok&hub.challenge=98765", nil)
	rec := httptest.NewRecorder()
	client.WebhookHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "98765" {
		t.Fatalf("unexpected verify response: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 2. Signature + event parsing
	payload := []byte(`{"entry":[{"changes":[{"value":{"calls":[{"id":"wacid.1","from":"15551234567","to":"15550000000","event":"terminate","session":{"sdp_type":"offer","sdp":""}}]}}]}]}`)
	mac := hmac.New(sha256.New, []byte("top_secret"))
	_, _ = mac.Write(payload)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if !client.VerifySignature(payload, sig) || client.VerifySignature(payload, "sha256=deadbeef") {
		t.Fatal("HMAC-SHA256 signature verification failed")
	}
	evs, err := ParseWebhookEvents(payload)
	if err != nil || len(evs) != 1 || evs[0].CallID != "wacid.1" {
		t.Fatalf("ParseWebhookEvents: evs=%+v err=%v", evs, err)
	}

	// 3. Graph API CallAction
	if err := client.CallAction(context.Background(), "wacid.1", "reject", ""); err != nil {
		t.Fatalf("CallAction: %v", err)
	}
	if actionPath != "/v21.0/100200300/calls" {
		t.Fatalf("unexpected Graph API path: %s", actionPath)
	}
}
