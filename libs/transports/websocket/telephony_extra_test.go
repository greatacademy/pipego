package websocket_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

// source: tests/test_vonage_serializer.py, test_genesys_serializer.py,
// test_exotel_serializer.py, test_jambonz_serializer.py, test_amazon_connect_serializer.py
func TestAdditionalTelephonySerializersRoundTrip(t *testing.T) {
	pcm := make([]byte, 320) // 10ms at 16kHz
	for i := range pcm {
		pcm[i] = byte(i % 127)
	}
	cases := []struct {
		name string
		ser  wstransport.FrameSerializer
		dtmf string
	}{
		{"vonage", wstransport.VonageSerializer{SampleRate: 16000}, `{"event":"dtmf","digit":"5"}`},
		{"genesys", wstransport.GenesysSerializer{SessionID: "s1", InputSampleRate: 16000}, `{"type":"dtmf","parameters":{"digit":"9"}}`},
		{"exotel", wstransport.ExotelSerializer{StreamSID: "ex1", InputSampleRate: 16000}, `{"event":"dtmf","dtmf":{"digit":"*"}}`},
		{"jambonz", wstransport.JambonzSerializer{SampleRate: 16000}, `{"type":"dtmf","digit":"#"}`},
		{"amazon_connect", wstransport.AmazonConnectSerializer{ContactID: "c1", InputSampleRate: 16000}, `{"event":"dtmf","digit":"0"}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, isBin, ok, err := tc.ser.Serialize(frames.NewOutputAudioRawFrame(pcm, 16000, 1))
			if err != nil || !ok || len(payload) == 0 {
				t.Fatalf("Serialize audio failed: ok=%v err=%v len=%d", ok, err, len(payload))
			}
			f, err := tc.ser.Deserialize(payload, isBin)
			if err != nil {
				t.Fatalf("Deserialize audio: %v", err)
			}
			if _, ok := f.(*frames.InputAudioRawFrame); !ok {
				t.Fatalf("expected InputAudioRawFrame, got %T", f)
			}

			// InterruptionFrame should produce a control clear payload.
			clr, _, ok, err := tc.ser.Serialize(frames.NewInterruptionFrame())
			if err != nil || !ok || len(clr) == 0 {
				t.Fatalf("Serialize interruption failed: ok=%v err=%v", ok, err)
			}

			// DTMF event should decode into InputDTMFFrame.
			df, err := tc.ser.Deserialize([]byte(tc.dtmf), false)
			if err != nil {
				t.Fatalf("Deserialize DTMF: %v", err)
			}
			if _, ok := df.(*frames.InputDTMFFrame); !ok {
				t.Fatalf("expected InputDTMFFrame, got %T", df)
			}
		})
	}
}

// source: tests/test_websocket_client_transport.py, tests/test_websocket_connect_backoff.py
func TestWebSocketClientTransportReconnects(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(ws.StatusNormalClosure, "")
		if conns.Add(1) == 1 {
			_ = conn.Close(ws.StatusInternalError, "drop first")
			return
		}
		_ = conn.Write(r.Context(), ws.MessageText, []byte(`{"type":"message","message":"reconnected-ok"}`))
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ct := wstransport.NewClientTransport(wstransport.ClientConfig{
		URL:              wsURL,
		ReconnectBackoff: 10 * time.Millisecond,
	})

	got := make(chan any, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tm, ok := f.(*frames.TransportMessageFrame); ok {
			got <- tm.Message
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(ct.Input(), sink, ct.Output())
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	select {
	case msg := <-got:
		if msg != "reconnected-ok" {
			t.Fatalf("got = %v, want reconnected-ok", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for client reconnect message")
	}
}
