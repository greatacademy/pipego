package smartturn_test

import (
	"encoding/binary"
	"math"
	"path/filepath"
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

// source: tests/test_base_smart_turn_buffer.py
func TestNativeSmartTurnONNXEmbeddedAndExternal(t *testing.T) {
	// 1. Embedded mode: extracts embedded cdylib into cache dir and loads embedded .onnx from memory.
	cacheDir := t.TempDir()
	rtEmbed, err := smartturn.NewNativeRuntime(smartturn.WithCacheDir(cacheDir))
	if err != nil {
		t.Fatalf("NewNativeRuntime (embedded): %v", err)
	}
	defer func() { _ = rtEmbed.Close() }()

	anEmbed, err := rtEmbed.NewAnalyzer(0.5, nil)
	if err != nil {
		t.Fatalf("NewAnalyzer (embedded): %v", err)
	}
	defer func() { _ = anEmbed.Close() }()

	// Synthesize 1s of 440Hz tone + 0.5s silence (16kHz mono PCM16).
	pcm := make([]byte, 24000*2)
	for i := range 16000 {
		sample := int16(0.2 * 32767.0 * math.Sin(2*math.Pi*440*float64(i)/16000.0))
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(sample))
	}

	anEmbed.AppendAudio(pcm, 16000)
	predEmbed, err := anEmbed.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("PredictEndOfTurn (embedded): %v", err)
	}
	if predEmbed.Probability < 0 || predEmbed.Probability > 1 {
		t.Fatalf("embedded probability out of range: %v", predEmbed.Probability)
	}

	// 2. External mode (Docker mode): explicit library path + explicit .onnx path on disk.
	modelPath := filepath.Join("assets", "smart-turn-v3.2-cpu.onnx")
	rtExt, err := smartturn.NewNativeRuntime(
		smartturn.WithLibraryPath(rtEmbed.LibraryPath()),
		smartturn.WithModelPath(modelPath),
	)
	if err != nil {
		t.Fatalf("NewNativeRuntime (external): %v", err)
	}
	defer func() { _ = rtExt.Close() }()

	anExt, err := rtExt.NewAnalyzer(0.5, nil)
	if err != nil {
		t.Fatalf("NewAnalyzer (external): %v", err)
	}
	defer func() { _ = anExt.Close() }()

	anExt.AppendAudio(pcm, 16000)
	predExt, err := anExt.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("PredictEndOfTurn (external): %v", err)
	}
	if math.Abs(predEmbed.Probability-predExt.Probability) > 1e-6 {
		t.Fatalf("embedded (%v) vs external (%v) probability mismatch", predEmbed.Probability, predExt.Probability)
	}

	anExt.Reset()
}
