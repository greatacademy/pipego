// Command voice-bot demonstrates a full end-to-end PipeGo real-time voice agent
// wiring WebSocket + Pion WebRTC transports, Rust WASM Silero VAD, TurnController,
// Deepgram STT, OpenAI LLM, Cartesia TTS, RTVI, and OpenTelemetry observability.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	dsp "github.com/greatacademy/pipego/libs/dsp/go"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	pipeotel "github.com/greatacademy/pipego/libs/otel"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/cartesia"
	"github.com/greatacademy/pipego/libs/providers/deepgram"
	"github.com/greatacademy/pipego/libs/providers/openai"
	"github.com/greatacademy/pipego/libs/rtvi"
	"github.com/greatacademy/pipego/libs/transports/webrtc"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
	"github.com/greatacademy/pipego/libs/turns"
	"github.com/greatacademy/pipego/libs/worker"
)

func buildVoicePipeline(
	ctx context.Context,
	dspRT *dsp.Runtime,
	inProc, outProc pipeline.Processor,
) (*pipeline.Pipeline, func(), error) {
	sess, err := dspRT.NewSession(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := sess.InitSileroVAD(ctx); err != nil {
		_ = sess.Close(ctx)
		return nil, nil, err
	}

	vadCtrl := audio.NewVADController(sess, audio.DefaultVADParams())
	turnCtrl := turns.NewTurnController(vadCtrl, turns.WithAllowInterruptions(true))

	lctx := llm.NewContext(llm.Message{
		Role:    llm.RoleSystem,
		Content: "You are a concise, helpful PipeGo real-time voice assistant.",
	})
	agg := llm.NewAggregatorPair(lctx)

	stt := deepgram.NewSTTService(deepgram.STTConfig{APIKey: os.Getenv("DEEPGRAM_API_KEY")})
	chat := openai.NewLLMService(openai.LLMConfig{APIKey: os.Getenv("OPENAI_API_KEY")})
	tts := cartesia.NewTTSService(cartesia.TTSConfig{
		APIKey:  os.Getenv("CARTESIA_API_KEY"),
		VoiceID: os.Getenv("CARTESIA_VOICE_ID"),
	})
	rtviProc := rtvi.NewProcessor(nil)

	p := pipeline.New(
		inProc,
		rtviProc,
		turnCtrl,
		stt,
		agg.User,
		chat,
		tts,
		outProc,
		agg.Assistant,
	)

	otelObs, _ := pipeotel.NewObserver(nil, nil)
	rtviObs := rtvi.NewObserver(func(msg rtvi.Message) {
		_ = p.QueueFrame(ctx, frames.NewTransportMessageUrgentFrame(msg), pipeline.Downstream)
	})
	p.SetObservers([]pipeline.Observer{otelObs, rtviObs})

	cleanup := func() { _ = sess.Close(context.Background()) }
	return p, cleanup, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dspRT, err := dsp.NewRuntime(ctx)
	if err != nil {
		slog.Error("failed to initialize Rust WASM DSP runtime", "error", err)
		os.Exit(1)
	}
	defer func() { _ = dspRT.Close(context.Background()) }()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.JSONSerializer{SampleRate: 16000}, nil)
		if err != nil {
			return
		}
		p, cleanup, err := buildVoicePipeline(r.Context(), dspRT, tr.Input(), tr.Output())
		if err != nil {
			slog.Error("build pipeline failed", "error", err)
			return
		}
		defer cleanup()

		runner := worker.NewRunner(worker.WithAutoEnd(true))
		runner.AddWorkers(worker.NewPipelineWorker("ws-bot", p, nil))
		_ = runner.Run(r.Context())
	})

	mux.HandleFunc("POST /webrtc/offer", func(w http.ResponseWriter, r *http.Request) {
		tr, err := webrtc.NewTransport(webrtc.Config{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		p, cleanup, err := buildVoicePipeline(ctx, dspRT, tr.Input(), tr.Output())
		if err != nil {
			_ = tr.Close()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		go func() {
			defer cleanup()
			defer func() { _ = tr.Close() }()
			_ = p.Run(ctx, nil)
		}()
		tr.ServeOfferHTTP(w, r)
	})

	srv := &http.Server{
		Addr:              ":7860",
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	slog.Info("PipeGo voice-bot listening", "addr", srv.Addr)
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server error", "error", err)
		os.Exit(1)
	}
}
