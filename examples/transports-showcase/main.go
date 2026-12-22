// Example transports-showcase demonstrates attaching a single reusable voice
// agent pipeline to multiple transports: SmallWebRTC (/api/offer + /webrtc-ui +
// Opus RED & RTP playout-delay), WebSocket/RTVI (/ws), and SIP RTP (G.722),
// mirroring Pipecat examples/transports.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
	siptransport "github.com/greatacademy/pipego/libs/transports/sip"
	webrtctransport "github.com/greatacademy/pipego/libs/transports/webrtc"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

func buildEchoAgentPipeline(ctx context.Context, in, out pipeline.Processor) *pipeline.Pipeline {
	rtviProc := rtvi.NewProcessor(nil)
	echoBot := pipeline.FuncProcessor("EchoBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			if tf, ok := f.(*frames.TranscriptionFrame); ok {
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Echo: "+tf.Text), pipeline.Downstream)
				return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})
	p := pipeline.New(in, rtviProc, echoBot, out)
	p.SetObservers([]pipeline.Observer{rtvi.NewObserver(func(m rtvi.Message) {
		_ = p.QueueFrame(ctx, frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
	})})
	return p
}

// newMultiTransportHandler exposes SmallWebRTC (/api/offer, /webrtc-ui) and
// WebSocket/RTVI (/ws) on a single net/http mux.
func newMultiTransportHandler() http.Handler {
	mux := http.NewServeMux()

	webrtcHandler := webrtctransport.NewRequestHandler(webrtctransport.Config{}, func(ctx context.Context, _ string, tr *webrtctransport.Transport) {
		p := buildEchoAgentPipeline(ctx, tr.Input(), tr.Output())
		if err := p.Start(ctx); err != nil {
			return
		}
		_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
		select {
		case <-ctx.Done():
		case <-p.Done():
		}
		_ = p.Stop(context.Background())
	})
	webrtcHandler.RegisterRoutes(mux)

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.RTVISerializer{SampleRate: 16000}, nil)
		if err != nil {
			return
		}
		defer func() { _ = tr.Close(1000, "done") }()

		p := buildEchoAgentPipeline(r.Context(), tr.Input(), tr.Output())
		if err := p.Start(r.Context()); err != nil {
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
		select {
		case <-r.Context().Done():
		case <-p.Done():
		}
		_ = p.Stop(context.Background())
	})

	return mux
}

func startSIPShowcase() (*siptransport.Transport, error) {
	return siptransport.NewTransport(siptransport.Config{
		Codec: audio.NewG722Codec(),
	})
}

func main() {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":7860"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           newMultiTransportHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	slog.Info("transports-showcase listening", "addr", addr, "routes", "/ws, /api/offer, /webrtc-ui")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited", "error", err)
	}
}
