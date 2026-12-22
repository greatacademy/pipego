// Command pipego is the CLI and development runner for PipeGo voice agents.
package main

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "pipego",
		Short: "PipeGo — high-concurrency Go + Rust voice & multimodal AI agent framework",
	}

	root.AddCommand(newInitCmd())
	root.AddCommand(newRunCmd())
	root.AddCommand(newServeCmd())
	root.AddCommand(newEvalCmd())
	root.AddCommand(newListCmd())
	root.AddCommand(newDoctorCmd())
	root.AddCommand(newVersionCmd())

	return root
}

func newEchoBotProcessor() pipeline.Processor {
	return pipeline.FuncProcessor("EchoBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
			_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Ack: "+strings.TrimSpace(tf.Text)), pipeline.Downstream)
			return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}
		return bp.PushFrame(ctx, f, dir)
	})
}

func main() {
	if err := newRootCmd().Execute(); err != nil {
		slog.Error("pipego command failed", "error", err)
		os.Exit(1)
	}
}
