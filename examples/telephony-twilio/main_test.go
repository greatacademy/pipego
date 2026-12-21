package main

import (
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestTelephonyTwilioExamplePipeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var class pipeline.VoicemailClassification
		procs := buildTelephonyProcessors(func(c pipeline.VoicemailClassification) {
			class = c
		})
		res, err := pipeline.RunTest(t.Context(), procs,
			frames.NewTranscriptionFrame("Welcome! Please press 1 for support.", "caller", "en"),
		)
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		if class != pipeline.ClassificationHuman {
			t.Fatalf("classification = %q, want human", class)
		}
		var digit string
		for _, f := range res.Downstream {
			if df, ok := f.(*frames.DTMFOutputFrame); ok {
				digit = df.Digit
			}
		}
		if digit != "1" {
			t.Fatalf("dtmf digit = %q, want 1", digit)
		}
	})
}
