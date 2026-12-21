// Command pipego is the CLI and development runner for PipeGo voice agents.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const version = "0.1.0-dev"

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "pipego",
		Short: "PipeGo — high-concurrency Go + Rust voice & multimodal AI agent framework",
	}

	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print PipeGo CLI version",
		Run: func(cmd *cobra.Command, _ []string) {
			_, _ = cmd.OutOrStdout().Write([]byte("pipego " + version + "\n"))
		},
	})

	root.AddCommand(&cobra.Command{
		Use:   "eval-smoke",
		Short: "Run a built-in self-test behavioral evaluation scenario",
		RunE: func(cmd *cobra.Command, _ []string) error {
			echoBot := pipeline.FuncProcessor("EchoBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
				if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
					_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Ack: "+strings.TrimSpace(tf.Text)), pipeline.Downstream)
					return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				}
				return bp.PushFrame(ctx, f, dir)
			})
			report, err := eval.RunScenario(cmd.Context(), eval.Scenario{
				Name: "smoke",
				Turns: []eval.Turn{{
					UserText:   "hello pipego",
					Assertions: []eval.Assertion{{Contains: "Ack: hello pipego"}},
				}},
			}, echoBot)
			if err != nil {
				return err
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			return enc.Encode(report)
		},
	})

	root.AddCommand(&cobra.Command{
		Use:   "eval [scenario.yaml]",
		Short: "Run behavioral evaluation scenarios from a YAML file against an echo bot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			scenarios, err := eval.LoadScenariosFile(args[0])
			if err != nil {
				return err
			}
			echoBot := pipeline.FuncProcessor("EchoBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
				if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream {
					_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
					_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Ack: "+strings.TrimSpace(tf.Text)), pipeline.Downstream)
					return bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
				}
				return bp.PushFrame(ctx, f, dir)
			})
			var reports []*eval.Report
			for _, sc := range scenarios {
				rep, err := eval.RunScenario(cmd.Context(), sc, echoBot)
				if err != nil {
					return err
				}
				reports = append(reports, rep)
			}
			return eval.WriteJSONL(cmd.OutOrStdout(), reports)
		},
	})

	return root
}

func main() {
	if err := newRootCmd().Execute(); err != nil {
		slog.Error("pipego command failed", "error", err)
		os.Exit(1)
	}
}
