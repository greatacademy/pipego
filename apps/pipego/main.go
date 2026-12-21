// Command pipego is the CLI and development runner for PipeGo voice agents.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	smartturn "github.com/greatacademy/pipego/libs/smartturn/go"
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

	root.AddCommand(newSmartTurnCmd())

	return root
}

func newSmartTurnCmd() *cobra.Command {
	var threshold float64
	var modelPath string
	var libPath string

	cmd := &cobra.Command{
		Use:   "smartturn [audio.wav]",
		Short: "Run SmartTurn v3.2 end-of-turn prediction on a WAV file (or built-in synthetic sample)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var opts []smartturn.NativeOption
			if modelPath != "" {
				opts = append(opts, smartturn.WithModelPath(modelPath))
			}
			if libPath != "" {
				opts = append(opts, smartturn.WithLibraryPath(libPath))
			}
			rt, err := smartturn.NewNativeRuntime(opts...)
			if err != nil {
				return err
			}
			defer func() { _ = rt.Close() }()

			analyzer, err := rt.NewAnalyzer(threshold, nil)
			if err != nil {
				return err
			}
			defer func() { _ = analyzer.Close() }()

			var pcm []byte
			sampleRate := 16000
			if len(args) == 1 {
				raw, err := os.ReadFile(args[0])
				if err != nil {
					return fmt.Errorf("read wav %q: %w", args[0], err)
				}
				decoded, wavFmt, err := audio.DecodeWAV(raw)
				if err != nil {
					return fmt.Errorf("decode wav %q: %w", args[0], err)
				}
				pcm = decoded
				sampleRate = wavFmt.SampleRate
			} else {
				// 1.0s 440Hz tone + 0.5s silence at 16kHz mono PCM16.
				pcm = make([]byte, 24000*2)
				for i := range 16000 {
					s := int16(0.2 * 32767.0 * math.Sin(2*math.Pi*440*float64(i)/16000.0))
					binary.LittleEndian.PutUint16(pcm[i*2:], uint16(s))
				}
			}

			analyzer.AppendAudio(pcm, sampleRate)
			pred, err := analyzer.PredictEndOfTurn(cmd.Context())
			if err != nil {
				return err
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			return enc.Encode(map[string]any{
				"complete":     pred.Complete,
				"probability":  pred.Probability,
				"threshold":    threshold,
				"library_path": rt.LibraryPath(),
			})
		},
	}
	cmd.Flags().Float64Var(&threshold, "threshold", 0.5, "End-of-turn completion probability threshold")
	cmd.Flags().StringVar(&modelPath, "model", "", "Path to smart-turn-v3.2-cpu.onnx (defaults to embedded model)")
	cmd.Flags().StringVar(&libPath, "lib", "", "Path to libpipego_smartturn.{dylib,so} (defaults to embedded library)")
	return cmd
}

func main() {
	if err := newRootCmd().Execute(); err != nil {
		slog.Error("pipego command failed", "error", err)
		os.Exit(1)
	}
}
