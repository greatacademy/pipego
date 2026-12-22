// Example rtvi-client-control demonstrates two interactive RTVI client/server
// control patterns over WebSocket (mirroring pipecat-examples/client-function-calling
// and pipecat-examples/push-to-talk):
//  1. Push-to-Talk (PTT): a frame gate toggled by RTVI client messages (`ptt-start`/`ptt-stop`).
//  2. Client Function Calling: the server asks the client to execute a local action
//     (`client-action`) and consumes the returned result via RTVI client-message callback.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/rtvi"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

// PTTGateProcessor forwards user audio and transcriptions only while push-to-talk
// is actively held by the client.
type PTTGateProcessor struct {
	*pipeline.BaseProcessor
	active atomic.Bool
}

func newPTTGateProcessor() *PTTGateProcessor {
	g := &PTTGateProcessor{}
	g.BaseProcessor = pipeline.NewBaseProcessor("PTTGate", g.handleFrame)
	return g
}

func (g *PTTGateProcessor) SetActive(on bool) { g.active.Store(on) }

func (g *PTTGateProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream && !g.active.Load() {
		switch frame.(type) {
		case *frames.InputAudioRawFrame, *frames.TranscriptionFrame:
			return nil // drop while PTT button is released
		}
	}
	return g.PushFrame(ctx, frame, dir)
}

func newRTVIClientControlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.RTVISerializer{SampleRate: 16000}, nil)
		if err != nil {
			return
		}
		defer func() { _ = tr.Close(1000, "done") }()

		ptt := newPTTGateProcessor()
		rtviProc := rtvi.NewProcessor(nil)

		var p *pipeline.Pipeline
		rtviProc.SetClientMessageHandler(func(ctx context.Context, msgType string, data any) (any, error) {
			switch msgType {
			case "ptt-start":
				ptt.SetActive(true)
				return map[string]any{"ptt": "active"}, nil
			case "ptt-stop":
				ptt.SetActive(false)
				return map[string]any{"ptt": "idle"}, nil
			case "client-tool-result":
				// Client executed a browser/device function and returned the result;
				// emit a confirmation bot response downstream.
				if p != nil {
					_ = p.QueueFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = p.QueueFrame(ctx, frames.NewLLMTextFrame("Client tool result received!"), pipeline.Downstream)
					_ = p.QueueFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				}
				return map[string]any{"accepted": true, "echo": data}, nil
			default:
				return map[string]any{"ignored": msgType}, nil
			}
		})

		bot := pipeline.FuncProcessor("ClientToolBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if dir == pipeline.Downstream {
				if tf, ok := f.(*frames.TranscriptionFrame); ok {
					// Request client-side tool execution via RTVI server-message.
					req := rtvi.NewMessage("server-message", map[string]any{
						"tool":   "get_device_battery",
						"prompt": tf.Text,
					})
					return bp.PushFrame(ctx, frames.NewTransportMessageUrgentFrame(req), pipeline.Downstream)
				}
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p = pipeline.New(tr.Input(), rtviProc, ptt, bot, tr.Output())
		p.SetObservers([]pipeline.Observer{rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(r.Context(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		})})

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

func main() {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":7861"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           newRTVIClientControlHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	slog.Info("rtvi-client-control listening", "addr", addr, "ws", "/ws")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited", "error", err)
	}
}
