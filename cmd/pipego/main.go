// Command pipego is the CLI and development runner for Pipego voice agents.
package main

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "pipego",
		Short: "Pipego — high-concurrency Go + Rust voice & multimodal AI agent framework",
	}

	root.PersistentFlags().String("home", "", "Override Pipego home directory (precedence: --home > PIPEGO_HOME > $XDG_CONFIG_HOME/pipego > ~/.pipego)")
	root.PersistentFlags().Bool("no-global-config", false, "Ignore global config file in $PIPEGO_HOME (also PIPEGO_NO_GLOBAL_CONFIG=1)")

	root.AddCommand(newInitCmd())
	root.AddCommand(newRunCmd())
	root.AddCommand(newServeCmd())
	root.AddCommand(newAgentCmd())
	root.AddCommand(newEvalCmd())
	root.AddCommand(newListCmd())
	root.AddCommand(newDoctorCmd())
	root.AddCommand(newVersionCmd())

	return root
}

func resolveCmdHome(cmd *cobra.Command) (PipegoHome, bool, error) {
	var homeFlag string
	var noGlobal bool
	if cmd != nil {
		pflags := cmd.Root().PersistentFlags()
		if v, err := pflags.GetString("home"); err == nil {
			homeFlag = v
		}
		if b, err := pflags.GetBool("no-global-config"); err == nil {
			noGlobal = b
		}
	}
	noGlobal = noGlobal || envBoolTrue(EnvNoGlobalConfig)
	home, err := ResolveHome(homeFlag)
	return home, noGlobal, err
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
