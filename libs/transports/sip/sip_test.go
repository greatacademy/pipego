package sip_test

import (
	"context"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	siptransport "github.com/greatacademy/pipego/libs/transports/sip"
)

// source: tests/test_sip_transport.py, tests/test_sip_connection.py
func TestSIPSDPNegotiationAndRTPLoopback(t *testing.T) {
	sdp := siptransport.BuildPCMUSDPAnswer("127.0.0.1", 40002)
	addr, err := siptransport.ParseSDPRTPAddr(sdp)
	if err != nil {
		t.Fatalf("ParseSDPRTPAddr: %v", err)
	}
	if addr != "127.0.0.1:40002" {
		t.Fatalf("got = %q, want = %q", addr, "127.0.0.1:40002")
	}

	peerA, err := siptransport.NewTransport(siptransport.Config{LocalIP: "127.0.0.1", InputSampleRate: 16000})
	if err != nil {
		t.Fatalf("peerA: %v", err)
	}
	defer func() { _ = peerA.Close() }()

	peerB, err := siptransport.NewTransport(siptransport.Config{LocalIP: "127.0.0.1", InputSampleRate: 16000})
	if err != nil {
		t.Fatalf("peerB: %v", err)
	}
	defer func() { _ = peerB.Close() }()

	if err := peerA.SetRemoteRTPAddr(peerB.LocalRTPAddr().String()); err != nil {
		t.Fatalf("SetRemoteRTPAddr: %v", err)
	}

	gotAudio := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.InputAudioRawFrame); ok {
			gotAudio <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	pB := pipeline.New(peerB.Input(), sink)
	if err := pB.Start(t.Context()); err != nil {
		t.Fatalf("pB.Start: %v", err)
	}
	defer func() { _ = pB.Stop(context.Background()) }()

	pA := pipeline.New(peerA.Output())
	if err := pA.Start(t.Context()); err != nil {
		t.Fatalf("pA.Start: %v", err)
	}
	defer func() { _ = pA.Stop(context.Background()) }()

	tone, _ := audio.GenerateDTMF('5', 16000, 20*time.Millisecond)
	_ = pA.QueueFrame(t.Context(), frames.NewOutputAudioRawFrame(tone, 16000, 1), pipeline.Downstream)

	select {
	case out := <-gotAudio:
		if len(out) == 0 {
			t.Fatalf("received empty RTP audio")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for SIP RTP loopback audio")
	}
}
