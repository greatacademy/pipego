// Example telephony-twilio demonstrates a Twilio Media Streams WebSocket bot
// wired with VoicemailDetector and IVRNavigator.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
	wstransport "github.com/greatacademy/pipego/libs/transports/websocket"
)

func buildTelephonyProcessors(onClassified func(pipeline.VoicemailClassification)) []pipeline.Processor {
	vm := pipeline.NewVoicemailDetector(nil, func(_ context.Context, c pipeline.VoicemailClassification, _ string) {
		if onClassified != nil {
			onClassified(c)
		}
	})
	ivr := llm.NewIVRNavigator(
		llm.IVRRule{PromptContains: "press 1 for support", Digit: "1"},
	)
	return []pipeline.Processor{vm, ivr}
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/twilio/ws", func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, &wstransport.TwilioSerializer{StreamSID: "MZ-demo", InputSampleRate: 16000}, nil)
		if err != nil {
			slog.Error("accept twilio ws failed", "error", err)
			return
		}
		procs := append([]pipeline.Processor{tr.Input()}, buildTelephonyProcessors(nil)...)
		procs = append(procs, tr.Output())
		p := pipeline.New(procs...)
		if err := p.Start(r.Context()); err != nil {
			slog.Error("pipeline start failed", "error", err)
			return
		}
		<-p.Done()
		_ = p.Stop(context.Background())
	})
	slog.Info("listening for Twilio Media Streams", "addr", ":7861")
	if err := http.ListenAndServe(":7861", mux); err != nil {
		slog.Error("server exited", "error", err)
		os.Exit(1)
	}
}
