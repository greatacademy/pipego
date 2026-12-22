package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"
)

type initOptions struct {
	Name              string
	Dir               string
	Mode              string
	RealtimeProvider  string
	Transport         string
	STT               string
	LLM               string
	TTS               string
	VAD               bool
	SmartTurn         bool
	FalseInterruption bool
}

func defaultInitOptions(name string) initOptions {
	return initOptions{
		Name:              name,
		Mode:              "cascade",
		RealtimeProvider:  "openai",
		Transport:         "webrtc",
		STT:               "deepgram",
		LLM:               "openai",
		TTS:               "cartesia",
		VAD:               true,
		SmartTurn:         true,
		FalseInterruption: true,
	}
}

func newInitCmd() *cobra.Command {
	opts := defaultInitOptions("")
	var listOptions bool

	cmd := &cobra.Command{
		Use:   "init [project-name]",
		Short: "Scaffold a PipeGo voice agent project (with bot.yaml, .env.example, AGENTS.md, Dockerfile)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if listOptions {
				listCmd := newListCmd()
				listCmd.SetOut(cmd.OutOrStdout())
				listCmd.SetArgs(nil)
				return listCmd.Execute()
			}
			if len(args) == 0 {
				return fmt.Errorf("project name is required (or run `pipego init quickstart`)")
			}
			opts.Name = args[0]
			if opts.Dir == "" {
				opts.Dir = opts.Name
			}
			if err := scaffoldProjectWithOptions(opts); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Created PipeGo %s project %q in %s\n", opts.Mode, opts.Name, opts.Dir)
			return nil
		},
	}

	cmd.Flags().StringVarP(&opts.Dir, "dir", "d", "", "Destination directory (defaults to ./<project-name>)")
	cmd.Flags().StringVar(&opts.Mode, "mode", opts.Mode, "Pipeline mode: cascade or realtime")
	cmd.Flags().StringVar(&opts.RealtimeProvider, "realtime", opts.RealtimeProvider, "Realtime provider when --mode=realtime (openai, google)")
	cmd.Flags().StringVar(&opts.Transport, "transport", opts.Transport, "Transport (webrtc, websocket, twilio, sip, local)")
	cmd.Flags().StringVar(&opts.STT, "stt", opts.STT, "STT provider (cascade mode)")
	cmd.Flags().StringVar(&opts.LLM, "llm", opts.LLM, "LLM provider (cascade mode)")
	cmd.Flags().StringVar(&opts.TTS, "tts", opts.TTS, "TTS provider (cascade mode)")
	cmd.Flags().BoolVar(&opts.VAD, "vad", opts.VAD, "Enable Silero VAD + TurnController")
	cmd.Flags().BoolVar(&opts.SmartTurn, "smartturn", opts.SmartTurn, "Enable SmartTurn v3.2 semantic end-of-turn detection")
	cmd.Flags().BoolVar(&opts.FalseInterruption, "false-interruption", opts.FalseInterruption, "Enable false-interruption pause/resume guard")
	cmd.Flags().BoolVar(&listOptions, "list-options", false, "Print all supported transports and providers")

	quickstart := &cobra.Command{
		Use:   "quickstart",
		Short: "Scaffold a zero-configuration WebRTC + OpenAI/Deepgram/Cartesia starter into ./pipego-quickstart",
		RunE: func(cmd *cobra.Command, _ []string) error {
			qs := defaultInitOptions("pipego-quickstart")
			qs.Dir = "pipego-quickstart"
			if opts.Dir != "" {
				qs.Dir = opts.Dir
			}
			if err := scaffoldProjectWithOptions(qs); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Created PipeGo quickstart project in %s\n", qs.Dir)
			return nil
		},
	}
	cmd.AddCommand(quickstart)
	return cmd
}

func envVarForProvider(category, name string) string {
	for _, e := range capabilityCatalog {
		if e.Category == category && e.Name == strings.ToLower(strings.TrimSpace(name)) {
			return e.EnvVar
		}
	}
	return ""
}

func renderEnvExample(opts initOptions) string {
	var keys []string
	addKey := func(k string) {
		if k != "" && !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	if strings.EqualFold(opts.Mode, "realtime") {
		addKey(envVarForProvider("realtime", opts.RealtimeProvider))
	} else {
		addKey(envVarForProvider("stt", opts.STT))
		addKey(envVarForProvider("llm", opts.LLM))
		addKey(envVarForProvider("tts", opts.TTS))
	}

	var b strings.Builder
	b.WriteString("# PipeGo provider credentials — copy to .env and fill in keys\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=\n", k)
	}
	b.WriteString("\n# Optional runtime overrides (precedence: Defaults < bot.yaml < PIPEGO_* < CLI flags)\n")
	b.WriteString("PIPEGO_ADDR=:7860\n")
	return b.String()
}

func renderBotYAML(opts initOptions) string {
	if strings.EqualFold(opts.Mode, "realtime") {
		return fmt.Sprintf(`addr: ":7860"
mode: realtime
realtime_provider: %s
transport: %s
vad_enabled: %t
smartturn_enabled: %t
false_interruption: %t
system_prompt: "You are a helpful, concise voice assistant."
`, opts.RealtimeProvider, opts.Transport, opts.VAD, opts.SmartTurn, opts.FalseInterruption)
	}
	return fmt.Sprintf(`addr: ":7860"
mode: cascade
transport: %s
stt: %s
llm: %s
tts: %s
vad_enabled: %t
smartturn_enabled: %t
false_interruption: %t
stream_pacer: true
system_prompt: "You are a helpful, concise voice assistant."
`, opts.Transport, opts.STT, opts.LLM, opts.TTS, opts.VAD, opts.SmartTurn, opts.FalseInterruption)
}

func renderMainGo(opts initOptions) string {
	if strings.EqualFold(opts.Mode, "realtime") {
		return `package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/openai"
	"github.com/greatacademy/pipego/libs/rtvi"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.RTVISerializer{SampleRate: 16000}, nil)
		if err != nil {
			slog.Warn("ws accept failed", "error", err)
			return
		}
		defer func() { _ = tr.Close(1000, "done") }()

		lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are a helpful real-time voice assistant."})
		p := pipeline.New(
			tr.Input(),
			rtvi.NewProcessor(nil),
			openai.NewRealtimeService(openai.RealtimeConfig{
				APIKey:  os.Getenv("OPENAI_API_KEY"),
				Context: lctx,
			}),
			tr.Output(),
		)
		p.SetObservers([]pipeline.Observer{rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(r.Context(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		})})
		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())
	})
	srv := &http.Server{Addr: ":7860", Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	slog.Info("listening", "addr", srv.Addr, "mode", "realtime")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
`
	}

	return `package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/providers/openai"
	"github.com/greatacademy/pipego/libs/rtvi"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.RTVISerializer{SampleRate: 16000}, nil)
		if err != nil {
			slog.Warn("ws accept failed", "error", err)
			return
		}
		defer func() { _ = tr.Close(1000, "done") }()

		lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are a helpful voice assistant."})
		p := pipeline.New(
			tr.Input(),
			rtvi.NewProcessor(nil),
			llm.NewUserAggregator(lctx),
			openai.NewLLMService(openai.LLMConfig{APIKey: os.Getenv("OPENAI_API_KEY")}),
			llm.NewAssistantAggregator(lctx),
			tr.Output(),
		)
		p.SetObservers([]pipeline.Observer{rtvi.NewObserver(func(m rtvi.Message) {
			_ = p.QueueFrame(r.Context(), frames.NewTransportMessageUrgentFrame(m), pipeline.Downstream)
		})})
		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())
	})
	srv := &http.Server{Addr: ":7860", Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	slog.Info("listening", "addr", srv.Addr, "mode", "cascade")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
`
}

func renderProjectAgentsMD(opts initOptions) string {
	return fmt.Sprintf(`# AGENTS.md — %s

Generated by `+"`pipego init`"+` (`+"`%s`"+` mode, transport=`+"`%s`"+`).

## Architecture
- Everything flows as typed `+"`frames.Frame`"+` objects through `+"`pipeline.Processor`"+` stages.
- Keep `+"`ProcessFrame`"+` handlers non-blocking; offload I/O or inference to goroutines and push results downstream.
- Use `+"`CGO_ENABLED=0`"+` and test with `+"`go test -race ./...`"+` + `+"`testing/synctest`"+` for timer/turn logic.

## Common Commands
- Run config-driven server: `+"`pipego serve --config bot.yaml`"+`
- Run interactive dev agent: `+"`pipego run --config bot.yaml`"+`
- Run behavioral evals: `+"`pipego eval run scenarios.yaml --bot-url ws://localhost:7860/ws`"+`
- Diagnose local VAD / SmartTurn / env keys: `+"`pipego doctor`"+`
`, opts.Name, opts.Mode, opts.Transport)
}

func scaffoldProjectWithOptions(opts initOptions) error {
	if opts.Mode != "cascade" && opts.Mode != "realtime" {
		return fmt.Errorf("invalid --mode %q (choose cascade or realtime)", opts.Mode)
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return fmt.Errorf("create project dir %q: %w", opts.Dir, err)
	}

	files := map[string]string{
		"go.mod": fmt.Sprintf(`module %s

go 1.27.2

require (
	github.com/greatacademy/pipego/libs/frames v0.0.0
	github.com/greatacademy/pipego/libs/llm v0.0.0
	github.com/greatacademy/pipego/libs/pipeline v0.0.0
	github.com/greatacademy/pipego/libs/providers/openai v0.0.0
	github.com/greatacademy/pipego/libs/rtvi v0.0.0
	github.com/greatacademy/pipego/libs/transports/websocket v0.0.0
)
`, opts.Name),
		"bot.yaml":     renderBotYAML(opts),
		".env.example": renderEnvExample(opts),
		"AGENTS.md":    renderProjectAgentsMD(opts),
		"main.go":      renderMainGo(opts),
		"Dockerfile": `# syntax=docker/dockerfile:1
FROM golang:1.27.2-bookworm AS builder
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -tags smartturn_external -trimpath -ldflags="-s -w" -o /out/bot .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/bot /usr/local/bin/bot
EXPOSE 7860
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/bot"]
`,
		"README.md": fmt.Sprintf(`# %s

Scaffolded with `+"`pipego init`"+` (mode: `+"`%s`"+`, transport: `+"`%s`"+`).

## Quick Start

`+"```bash"+`
cp .env.example .env
# Fill in required API keys, then run with the PipeGo binary:
pipego serve --config bot.yaml

# Or build and run the standalone Go server:
go run .
`+"```"+`
`, opts.Name, opts.Mode, opts.Transport),
	}

	for rel, content := range files {
		full := filepath.Join(opts.Dir, rel)
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			return fmt.Errorf("write %q: %w", full, err)
		}
	}
	return nil
}
