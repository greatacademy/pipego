// Example moq-agent demonstrates an announcement-driven multi-session voice
// agent server over Media over QUIC (MoQ) using libs/transports/moq with G.722
// wideband audio and control-track framing (mirroring pipecat-examples/moq/agent-server).
package main

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/transports/moq"
)

// MoQSessionServer spawns an isolated PipeGo pipeline for each announced MoQ
// room namespace (matching Pipecat's announcement-driven MoQ agent server).
type MoQSessionServer struct {
	mu       sync.Mutex
	sessions map[string]context.CancelFunc
}

func newMoQSessionServer() *MoQSessionServer {
	return &MoQSessionServer{sessions: make(map[string]context.CancelFunc)}
}

// HandleAnnounce attaches a MoQ Transport to (in, out) for namespace and runs
// an echo voice agent until ctx or the peer stream closes.
func (s *MoQSessionServer) HandleAnnounce(ctx context.Context, namespace string, in io.Reader, out io.Writer) error {
	sessCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.sessions[namespace] = cancel
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.sessions, namespace)
		s.mu.Unlock()
	}()

	tr := moq.NewTransport(moq.Config{
		Namespace:  namespace,
		SampleRate: 16000,
		Codec:      audio.NewG722Codec(),
	}, out)

	agent := pipeline.FuncProcessor("MoQAgent", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.InputAudioRawFrame:
				// Echo processed wideband audio back to the MoQ peer.
				return bp.PushFrame(ctx, frames.NewOutputAudioRawFrame(v.Audio, v.SampleRate, v.NumChannels), pipeline.Downstream)
			case *frames.TransportMessageFrame:
				return bp.PushFrame(ctx, frames.NewTransportMessageFrame(map[string]any{
					"namespace": namespace,
					"ack":       v.Message,
				}), pipeline.Downstream)
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(tr.Input(), agent, tr.Output())
	if err := p.Start(sessCtx); err != nil {
		return err
	}
	defer func() { _ = p.Stop(context.Background()) }()
	_ = p.QueueFrame(sessCtx, frames.NewStartFrame(), pipeline.Downstream)

	return tr.ServeReader(sessCtx, in)
}

func runMoQDemo(ctx context.Context) (gotAudio bool, gotControl bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	// Full-duplex pipes simulating a MoQ relay stream between client and agent server.
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	server := newMoQSessionServer()
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- server.HandleAnnounce(ctx, "pipego/room-42", c2sR, s2cW)
		_ = s2cW.Close()
	}()

	client := moq.NewTransport(moq.Config{
		Namespace:  "pipego/room-42",
		SampleRate: 16000,
		Codec:      audio.NewG722Codec(),
	}, c2sW)

	hOut, err := pipeline.NewHarness(ctx, client.Output())
	if err != nil {
		return false, false, err
	}
	defer func() { _ = hOut.Close() }()

	hIn, err := pipeline.NewHarness(ctx, client.Input())
	if err != nil {
		return false, false, err
	}
	defer func() { _ = hIn.Close() }()

	go func() { _ = client.ServeReader(ctx, s2cR) }()

	// Publish one 20ms G.722 audio frame and one control message over MoQ.
	_ = hOut.Push(ctx, frames.NewOutputAudioRawFrame(make([]byte, 640), 16000, 1))
	_ = hOut.Push(ctx, frames.NewTransportMessageFrame(map[string]any{"event": "hello-moq"}))

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (!gotAudio || !gotControl) {
		for _, f := range hIn.Downstream() {
			switch f.(type) {
			case *frames.InputAudioRawFrame:
				gotAudio = true
			case *frames.TransportMessageFrame:
				gotControl = true
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	_ = c2sW.Close()
	cancel()
	<-srvDone
	return gotAudio, gotControl, nil
}

func main() {
	gotAudio, gotCtrl, err := runMoQDemo(context.Background())
	if err != nil {
		slog.Error("moq-agent failed", "error", err)
		return
	}
	slog.Info("moq-agent loopback completed", "audio_echoed", gotAudio, "control_acked", gotCtrl)
}
