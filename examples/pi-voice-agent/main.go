// Command pi-voice-agent demonstrates integrating Pi as an Agent Harness
// inside a PipeGo voice server over Pi JSONL RPC (`harness/pi/rpc`),
// supporting both Mode A (inline Processor) and Mode B (fast-voice foreground +
// asynchronous background harness Worker).
//
// To embed Pi directly in-process inside a monolithic desktop/server binary
// with an isolated application AppHome directory, swap `pirpc.NewBackend` for
// `piembed.NewBackend` from `github.com/greatacademy/pipego/harness/pi/embed`
// (or `pidur.NewBackend` from `github.com/greatacademy/pipego/harness/pi/durable`).
//
// Usage:
//
//	# Mode A (inline, spawns `pi --mode rpc` subprocess):
//	go run ./pi-voice-agent --mode inline --model openai/gpt-5
//
//	# Mode A against a shared `pi --mode rpc --listen /tmp/pi.sock` daemon:
//	go run ./pi-voice-agent --mode inline --socket /tmp/pi.sock
//
//	# Mode B (fast foreground voice LLM + async background Pi Worker):
//	go run ./pi-voice-agent --mode worker
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/harness"
	pirpc "github.com/greatacademy/pipego/harness/pi/rpc"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/openai"
	"github.com/greatacademy/pipego/rtvi"
	wstransport "github.com/greatacademy/pipego/transports/websocket"
	"github.com/greatacademy/pipego/worker"
)

func splitModelSpec(spec string) (provider, model string) {
	if p, m, ok := strings.Cut(strings.TrimSpace(spec), "/"); ok {
		return p, m
	}
	return "", strings.TrimSpace(spec)
}

func buildInlinePipeline(tr *wstransport.Transport, sess harness.Session) *pipeline.Pipeline {
	rp := rtvi.NewProcessor(nil)
	harness.NewRTVIBridge(sess).Attach(rp, nil)

	proc := harness.NewProcessor(sess, harness.ProcessorConfig{
		InterruptPolicy:    harness.InterruptSteer,
		CloseSessionOnStop: true,
	})
	p := pipeline.New(tr.Input(), rp, proc, tr.Output())
	p.SetObservers([]pipeline.Observer{
		rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(context.Background(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		}),
	})
	return p
}

func buildAsyncWorkerPipeline(
	tr *wstransport.Transport,
	fgCaller *worker.BaseWorker,
	sess harness.Session,
	openAIKey string,
) *pipeline.Pipeline {
	rp := rtvi.NewProcessor(nil)
	harness.NewRTVIBridge(sess).Attach(rp, nil)

	lctx := llm.NewContext(llm.Message{
		Role: llm.RoleSystem,
		Content: "You are a fast, friendly voice front-end for a coding agent harness. " +
			"Use dispatch_agent_task for file, shell, or multi-step work, steer_agent_task when the user redirects mid-flight, " +
			"and summarize progress in 1-2 short spoken sentences.",
	})

	var p *pipeline.Pipeline
	harness.RegisterDelegationTools(lctx, fgCaller, "coding-harness", harness.DelegationOptions{
		Async: true,
		OnUpdate: func(u harness.TaskUpdate) {
			if p != nil {
				msg := harness.ServerMessage(harness.MsgAgentTaskStatus, u)
				_ = p.QueueFrame(context.Background(), frames.NewTransportMessageUrgentFrame(msg), pipeline.Downstream)
			}
		},
		OnComplete: func(res harness.TaskResult, err error) {
			if p == nil {
				return
			}
			summary := res.Reply
			if err != nil {
				summary = "Background task failed: " + err.Error()
			}
			if summary != "" {
				_ = p.QueueFrame(context.Background(), frames.NewTTSSpeakFrame(summary), pipeline.Downstream)
			}
		},
	})

	var brain pipeline.Processor
	if openAIKey != "" {
		brain = openai.NewLLMService(openai.LLMConfig{APIKey: openAIKey})
	} else {
		brain = pipeline.FuncProcessor("VoiceFrontEndFallback", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
				_, _ = lctx.InvokeTool(ctx, "dispatch_agent_task", map[string]any{"task": tf.Text})
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Got it, running that in the background now."), pipeline.Downstream)
				return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			}
			return bp.PushFrame(ctx, f, dir)
		})
	}

	p = pipeline.New(
		tr.Input(),
		rp,
		llm.NewUserAggregator(lctx),
		brain,
		llm.NewAssistantAggregator(lctx),
		tr.Output(),
	)
	p.SetObservers([]pipeline.Observer{
		rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(context.Background(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		}),
	})
	return p
}

func main() {
	var (
		addr       = flag.String("addr", ":7860", "HTTP/WebSocket listen address")
		mode       = flag.String("mode", "inline", "Harness wiring mode: inline (Mode A) or worker (Mode B)")
		workDir    = flag.String("cwd", ".", "Project working directory for the coding harness")
		socket     = flag.String("socket", "", "Optional `pi --mode rpc --listen` Unix socket path")
		piBin      = flag.String("pi-bin", "pi", "Path to pi executable when --socket is empty")
		sessionDir = flag.String("session-dir", "", "Optional `--session-dir` passed to subprocess pi")
		modelSpec  = flag.String("model", "", "Optional provider/model spec (e.g. openai/gpt-5)")
	)
	flag.Parse()

	provider, model := splitModelSpec(*modelSpec)
	backend := pirpc.NewBackend(pirpc.Config{
		SocketPath: *socket,
		Command:    *piBin,
		SessionDir: *sessionDir,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.RTVISerializer{SampleRate: 16000}, nil)
		if err != nil {
			slog.Warn("ws accept failed", "error", err)
			return
		}
		defer func() { _ = tr.Close(1000, "done") }()

		sess, err := backend.Open(r.Context(), harness.SessionOptions{
			WorkDir:  *workDir,
			Provider: provider,
			Model:    model,
		})
		if err != nil {
			slog.Error("open harness session failed", "error", err)
			return
		}

		if *mode == "worker" {
			bgWorker := harness.NewWorker(sess, harness.WorkerConfig{
				Name:               "coding-harness",
				CloseSessionOnStop: true,
			})
			fgCaller := worker.NewBaseWorker("voice-frontend")
			p := buildAsyncWorkerPipeline(tr, fgCaller, sess, os.Getenv("OPENAI_API_KEY"))

			runner := worker.NewRunner(worker.WithAutoEnd(false))
			runner.AddWorkers(fgCaller, bgWorker)
			runCtx, cancel := context.WithCancel(r.Context())
			defer cancel()
			go func() { _ = runner.Run(runCtx) }()

			if err := p.Start(r.Context()); err != nil {
				slog.Error("pipeline start failed", "error", err)
				return
			}
			_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
			<-p.Done()
			_ = p.Stop(context.Background())
			return
		}

		p := buildInlinePipeline(tr, sess)
		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())
	})

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	slog.Info("pi-voice-agent listening", "addr", *addr, "mode", *mode)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
