package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
)

func newInitCmd() *cobra.Command {
	var targetDir string

	cmd := &cobra.Command{
		Use:   "init [project-name]",
		Short: "Scaffold a new PipeGo voice agent project",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			dir := targetDir
			if dir == "" {
				dir = name
			}
			if err := scaffoldProject(dir, name); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Created PipeGo project %q in %s\n", name, dir)
			return nil
		},
	}

	cmd.Flags().StringVarP(&targetDir, "dir", "d", "", "Destination directory (defaults to ./<project-name>)")
	return cmd
}

func scaffoldProject(dir, name string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create project dir %q: %w", dir, err)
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
`, name),
		"bot.yaml": `addr: ":7860"
transport: websocket
stt: deepgram
llm: openai
model: gpt-4o-mini
tts: cartesia
system_prompt: "You are a helpful, concise voice assistant."
`,
		"main.go": `package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"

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
		tr, err := wstransport.Accept(w, r, wstransport.JSONSerializer{SampleRate: 16000}, nil)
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
		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		_ = p.QueueFrame(r.Context(), frames.NewStartFrame(), pipeline.Downstream)
		<-p.Done()
		_ = p.Stop(context.Background())
	})
	slog.Info("listening", "addr", ":7860")
	if err := http.ListenAndServe(":7860", mux); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
`,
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

Scaffolded with `+"`pipego init`"+`.

## Quick Start

`+"```bash"+`
export OPENAI_API_KEY=...
go run .
# Or run via pipego CLI with bot.yaml:
pipego serve --config bot.yaml
`+"```"+`
`, name),
	}

	for rel, content := range files {
		full := filepath.Join(dir, rel)
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			return fmt.Errorf("write %q: %w", full, err)
		}
	}
	return nil
}
