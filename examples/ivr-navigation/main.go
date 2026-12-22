// Example ivr-navigation demonstrates automated phone-tree traversal combining
// llm.IVRNavigator (deterministic rules + goal-driven XML decisions + adaptive
// VAD stop_secs), audio.DTMFAggregator, and SIP G.722 transport (mirroring
// pipecat-examples/ivr-navigation).
package main

import (
	"context"
	"log/slog"
	"strings"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	siptransport "github.com/greatacademy/pipego/libs/transports/sip"
)

type ivrRunSummary struct {
	DigitsPressed []string
	AggregatedPIN string
	Statuses      []string
	VADStopSecs   []float64
	SIPReady      bool
}

func runIVRNavigationDemo(ctx context.Context) (ivrRunSummary, error) {
	// Verify SIP G.722 telephony transport initialization for dial-out calls.
	sipTr, err := siptransport.NewTransport(siptransport.Config{
		Codec: audio.NewG722Codec(),
	})
	if err != nil {
		return ivrRunSummary{}, err
	}
	defer func() { _ = sipTr.Close() }()

	// Goal-driven IVRNavigator with both deterministic rules and LLM-style XML decisioning.
	nav := llm.NewGoalIVRNavigator(
		"Reach scheduling desk and enter member PIN 4821",
		func(_ context.Context, _ string, history []llm.Message) (string, error) {
			if len(history) == 0 {
				return "<ivr>wait</ivr>", nil
			}
			last := strings.ToLower(history[len(history)-1].Content)
			switch {
			case strings.Contains(last, "pin"):
				return "<mode>ivr</mode><ivr>4821#</ivr>", nil
			case strings.Contains(last, "sarah from scheduling"):
				return "<mode>conversation</mode><ivr>completed</ivr>", nil
			default:
				return "<ivr>wait</ivr>", nil
			}
		},
		llm.IVRRule{PromptContains: "appointments", Digit: "2"},
	)
	nav.SetVADStopSecs(2.0, 0.8)

	res, err := pipeline.RunTest(ctx, []pipeline.Processor{nav},
		frames.NewTranscriptionFrame("Press 1 for billing or 2 for appointments.", "ivr", "en"),
		frames.NewTranscriptionFrame("Please enter your 4-digit member PIN followed by pound.", "ivr", "en"),
		frames.NewTranscriptionFrame("Hi, this is Sarah from scheduling, how can I help?", "agent", "en"),
	)
	if err != nil {
		return ivrRunSummary{}, err
	}

	dtmfAgg := audio.NewDTMFAggregator("#")
	var out ivrRunSummary
	out.SIPReady = sipTr.LocalRTPAddr() != nil
	for _, f := range res.Downstream {
		switch v := f.(type) {
		case *frames.DTMFOutputFrame:
			out.DigitsPressed = append(out.DigitsPressed, v.Digit)
			for _, ch := range v.Digit {
				if seq, complete := dtmfAgg.PushDigit(string(ch)); complete {
					out.AggregatedPIN = seq
				}
			}
		case *frames.IVRStatusFrame:
			out.Statuses = append(out.Statuses, string(v.Status))
		case *frames.VADParamsUpdateFrame:
			if v.StopSecs != nil {
				out.VADStopSecs = append(out.VADStopSecs, *v.StopSecs)
			}
		}
	}
	return out, nil
}

func main() {
	summary, err := runIVRNavigationDemo(context.Background())
	if err != nil {
		slog.Error("ivr-navigation failed", "error", err)
		return
	}
	slog.Info("ivr navigation completed",
		"digits", summary.DigitsPressed,
		"pin", summary.AggregatedPIN,
		"statuses", summary.Statuses,
		"vad_stop_secs", summary.VADStopSecs,
	)
}
