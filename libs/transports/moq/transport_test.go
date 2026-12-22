package moq

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestMoQTransportLoopbackWithG722(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pr, pw := io.Pipe()
	sender := NewTransport(Config{
		Namespace:  "live/room1",
		SampleRate: 16000,
		Codec:      audio.NewG722Codec(),
	}, pw)
	receiver := NewTransport(Config{
		Namespace:  "live/room1",
		SampleRate: 16000,
		Codec:      audio.NewG722Codec(),
	}, nil)

	hOut, err := pipeline.NewHarness(ctx, sender.Output())
	if err != nil {
		t.Fatalf("hOut: %v", err)
	}
	defer func() { _ = hOut.Close() }()

	hIn, err := pipeline.NewHarness(ctx, receiver.Input())
	if err != nil {
		t.Fatalf("hIn: %v", err)
	}
	defer func() { _ = hIn.Close() }()

	go func() { _ = receiver.ServeReader(ctx, pr) }()

	_ = hOut.Push(ctx, frames.NewOutputAudioRawFrame(make([]byte, 640), 16000, 1))
	_ = hOut.Push(ctx, frames.NewTransportMessageFrame(map[string]any{"track": "ok"}))

	deadline := time.Now().Add(time.Second)
	var gotAudio, gotMsg bool
	for time.Now().Before(deadline) && (!gotAudio || !gotMsg) {
		for _, f := range hIn.Downstream() {
			switch f.(type) {
			case *frames.InputAudioRawFrame:
				gotAudio = true
			case *frames.TransportMessageFrame:
				gotMsg = true
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	_ = pw.Close()
	if !gotAudio || !gotMsg {
		t.Fatalf("expected MoQ audio (%v) and control message (%v)", gotAudio, gotMsg)
	}
}
