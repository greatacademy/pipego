package webrtc_test

import (
	"context"
	"testing"
	"time"

	pion "github.com/pion/webrtc/v4"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	webrtctransport "github.com/greatacademy/pipego/libs/transports/webrtc"
)

func TestWebRTCDataChannelRoundTrip(t *testing.T) {
	srv, err := webrtctransport.NewTransport(webrtctransport.Config{})
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	defer func() { _ = srv.Close() }()

	echo := pipeline.FuncProcessor("EchoMsg", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tm, ok := f.(*frames.TransportMessageFrame); ok && dir == pipeline.Downstream {
			if s, ok := tm.Message.(string); ok {
				return bp.PushFrame(ctx, frames.NewTransportMessageFrame("echo:"+s), dir)
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(srv.Input(), echo, srv.Output())
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("p.Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	// Create a client PeerConnection and DataChannel to talk to srv.
	clientPC, err := pion.NewPeerConnection(pion.Configuration{})
	if err != nil {
		t.Fatalf("client NewPeerConnection: %v", err)
	}
	defer func() { _ = clientPC.Close() }()

	dc, err := clientPC.CreateDataChannel("rtvi", nil)
	if err != nil {
		t.Fatalf("CreateDataChannel: %v", err)
	}

	got := make(chan string, 1)
	dc.OnOpen(func() {
		_ = dc.SendText("ping")
	})
	dc.OnMessage(func(msg pion.DataChannelMessage) {
		got <- string(msg.Data)
	})

	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}
	gather := pion.GatheringCompletePromise(clientPC)
	if err := clientPC.SetLocalDescription(offer); err != nil {
		t.Fatalf("SetLocalDescription: %v", err)
	}
	<-gather

	answer, err := srv.HandleOffer(t.Context(), *clientPC.LocalDescription())
	if err != nil {
		t.Fatalf("HandleOffer: %v", err)
	}
	if err := clientPC.SetRemoteDescription(answer); err != nil {
		t.Fatalf("SetRemoteDescription: %v", err)
	}

	select {
	case res := <-got:
		if res != "echo:ping" {
			t.Fatalf("got = %q, want = %q", res, "echo:ping")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for WebRTC DataChannel echo")
	}
}
