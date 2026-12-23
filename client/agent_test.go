package client_test

import (
	"testing"

	"github.com/greatacademy/pipego/client"
	"github.com/greatacademy/pipego/harness"
	"github.com/greatacademy/pipego/rtvi"
)

func TestParseAgentEventAndDecodeUIRequest(t *testing.T) {
	msg, ok := harness.EventToRTVI(harness.Event{
		Type: harness.EventUIRequest,
		UIRequest: &harness.UIRequest{
			ID:      "ui-7",
			Method:  "confirm",
			Title:   "Approve bash",
			Message: "Run go test?",
		},
	})
	if !ok {
		t.Fatalf("expected EventToRTVI to emit server-message")
	}

	ev, parsed := client.ParseAgentEvent(msg)
	if !parsed || ev.Type != harness.MsgAgentUIRequest {
		t.Fatalf("ParseAgentEvent = (%+v, %v), want %q", ev, parsed, harness.MsgAgentUIRequest)
	}
	req, err := ev.DecodeUIRequest()
	if err != nil {
		t.Fatalf("DecodeUIRequest: %v", err)
	}
	if req.ID != "ui-7" || req.Method != "confirm" || req.Title != "Approve bash" {
		t.Fatalf("unexpected UIRequest: %+v", req)
	}

	// Non-agent server messages are cleanly ignored.
	if _, ok := client.ParseAgentEvent(rtvi.NewMessage("server-message", map[string]any{"t": "custom.ping"})); ok {
		t.Fatalf("expected non-agent server-message to return false")
	}
}
