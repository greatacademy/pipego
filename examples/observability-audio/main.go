// Example observability-audio demonstrates OpenTelemetry pipeline observation,
// stereo user+bot WAV recording to LocalFileStorage, equal-power background
// audio mixing, and SessionReport generation (mirroring Pipecat
// examples/observability and examples/audio).
package main

import (
	"context"
	"encoding/binary"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/eval"
	"github.com/greatacademy/pipego/libs/frames"
	pipeotel "github.com/greatacademy/pipego/libs/otel"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type observabilityResult struct {
	FramesPushed  int64
	Interruptions int64
	WAVPath       string
	WAVBytes      int
	Report        *eval.SessionReport
}

func makeTonePCM16(samples int, amp int16) []byte {
	b := make([]byte, samples*2)
	for i := range samples {
		v := amp
		if i%2 == 1 {
			v = -amp
		}
		binary.LittleEndian.PutUint16(b[i*2:], uint16(v))
	}
	return b
}

func runObservabilityAndAudioDemo(ctx context.Context, outDir string) (observabilityResult, error) {
	otelObs, err := pipeotel.NewObserver(nil, nil)
	if err != nil {
		return observabilityResult{}, err
	}
	reporter := eval.NewSessionReportBuilder("obs-sess-1", eval.DefaultRecordingOptions())

	recorder := audio.NewBufferRecorder(16000, true) // stereo: L=user, R=bot
	ambient := audio.ClipConfig{
		PCM:        makeTonePCM16(320, 400),
		Volume:     0.25,
		Loop:       true,
		SampleRate: 16000,
	}
	mixer := audio.NewBackgroundAudioPlayer(16000, &ambient, nil)

	audioDone := make(chan struct{}, 1)
	bot := pipeline.FuncProcessor("AudioBot", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.InputAudioRawFrame:
				recorder.AppendUser(v.Audio)
			case *frames.TranscriptionFrame:
				_ = bp.PushFrame(ctx, frames.NewMetricsFrame(
					frames.MetricsData{Kind: frames.MetricsKindTTFB, Processor: "DemoLLM", Model: "demo", Value: 0.12},
					frames.MetricsData{Kind: frames.MetricsKindLLMUsage, Processor: "DemoLLM", PromptTok: 20, ComplTok: 8},
				), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMTextFrame("Recorded and observed!"), pipeline.Downstream)
				_ = bp.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)

				botPCM := mixer.Mix(makeTonePCM16(320, 2000))
				recorder.AppendBot(botPCM)
				err := bp.PushFrame(ctx, frames.NewTTSAudioRawFrame(botPCM, 16000, 1), pipeline.Downstream)
				select {
				case audioDone <- struct{}{}:
				default:
				}
				return err
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(bot)
	p.SetObservers([]pipeline.Observer{otelObs, reporter})
	if err := p.Start(ctx); err != nil {
		return observabilityResult{}, err
	}

	_ = p.QueueFrame(ctx, frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewInputAudioRawFrame(makeTonePCM16(320, 1500), 16000, 1), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewTranscriptionFrame("Hello observability", "u1", "en"), pipeline.Downstream)
	<-audioDone
	_ = p.QueueFrame(ctx, frames.NewInterruptionFrame(), pipeline.Downstream)
	_ = p.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()
	_ = p.Stop(context.Background())

	wavBytes := recorder.ExportWAV()
	storage := audio.LocalFileStorage{Dir: outDir}
	if err := storage.Save(ctx, "session.wav", wavBytes); err != nil {
		return observabilityResult{}, err
	}
	framesCnt, intrCnt := otelObs.Stats()
	return observabilityResult{
		FramesPushed:  framesCnt,
		Interruptions: intrCnt,
		WAVPath:       filepath.Join(outDir, "session.wav"),
		WAVBytes:      len(wavBytes),
		Report:        reporter.Build(),
	}, nil
}

func main() {
	outDir := filepath.Join(os.TempDir(), "pipego-obs-audio")
	res, err := runObservabilityAndAudioDemo(context.Background(), outDir)
	if err != nil {
		slog.Error("observability-audio failed", "error", err)
		os.Exit(1)
	}
	slog.Info("observability-audio completed",
		"frames_pushed", res.FramesPushed,
		"interruptions", res.Interruptions,
		"wav_path", res.WAVPath,
		"wav_bytes", res.WAVBytes,
		"prompt_tokens", res.Report.PromptTokens,
	)
}
