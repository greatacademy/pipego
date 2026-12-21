package smartturn_test

import (
	"testing"

	smartturn "github.com/greatacademy/pipego/libs/smartturn/go"
)

func TestWASMSmartTurnAnalyzer(t *testing.T) {
	rt, err := smartturn.NewRuntime(t.Context())
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() { _ = rt.Close(t.Context()) }()

	analyzer, err := rt.NewAnalyzer(t.Context(), 0.5, nil)
	if err != nil {
		t.Fatalf("NewAnalyzer: %v", err)
	}
	defer func() { _ = analyzer.Close(t.Context()) }()

	// Feed 1s of 16kHz silence (32,000 bytes).
	analyzer.AppendAudio(make([]byte, 32000), 16000)
	pred, err := analyzer.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("PredictEndOfTurn: %v", err)
	}
	if pred.Probability < 0 || pred.Probability > 1 {
		t.Fatalf("probability out of range: %v", pred.Probability)
	}
	analyzer.Reset()
}
