package smartturn_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/greatacademy/pipego/smartturn"
)

func TestMain(m *testing.M) {
	var cleanupDir string
	if os.Getenv(smartturn.EnvCacheDir) == "" {
		if dir, err := os.MkdirTemp("", "pipego-smartturn-test-*"); err == nil {
			_ = os.Setenv(smartturn.EnvCacheDir, dir)
			cleanupDir = dir
		}
	}
	code := m.Run()
	if cleanupDir != "" {
		_ = os.RemoveAll(cleanupDir)
	}
	os.Exit(code)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestWASMSmartTurnAnalyzerAndPureGoONNXParity(t *testing.T) {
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

	// Synthesize 1s of 440Hz tone + 0.5s silence (16kHz mono PCM16).
	pcm := make([]byte, 24000*2)
	for i := range 16000 {
		sample := int16(0.2 * 32767.0 * math.Sin(2*math.Pi*440*float64(i)/16000.0))
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(sample))
	}

	analyzer.AppendAudio(pcm, 16000)
	predWASM, err := analyzer.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("PredictEndOfTurn (WASM+PureGoONNX): %v", err)
	}
	if predWASM.Probability < 0 || predWASM.Probability > 1 {
		t.Fatalf("probability out of range: %v", predWASM.Probability)
	}

	// Verify NativeRuntime matches PureGoEngine neural inference within numerical tolerance.
	rtNative, err := smartturn.NewNativeRuntime(smartturn.WithCacheDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewNativeRuntime: %v", err)
	}
	defer func() { _ = rtNative.Close() }()

	anNative, err := rtNative.NewAnalyzer(0.5, nil)
	if err != nil {
		t.Fatalf("NewAnalyzer (native): %v", err)
	}
	defer func() { _ = anNative.Close() }()

	anNative.AppendAudio(pcm, 16000)
	predNative, err := anNative.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("PredictEndOfTurn (native): %v", err)
	}
	if predWASM.Complete != predNative.Complete {
		t.Fatalf("pure-Go ONNX (complete=%v, p=%v) vs ORT native (complete=%v, p=%v) decision diverged",
			predWASM.Complete, predWASM.Probability, predNative.Complete, predNative.Probability)
	}
	// On x86_64 CPUs without AVX-512 VNNI, ONNX Runtime's MLAS QGemm falls back
	// to AVX2 vpmaddubsw (16-bit saturating u8s8 accumulation), introducing up to
	// ~0.03 probability drift compared to exact FP32 / ARM64 sdot / VNNI vpdpbusd.
	tol := 5e-3
	if runtime.GOARCH == "amd64" {
		tol = 5e-2
	}
	if math.Abs(predWASM.Probability-predNative.Probability) > tol {
		t.Fatalf("pure-Go ONNX (%v) vs ORT native (%v) probability diverged beyond %v", predWASM.Probability, predNative.Probability, tol)
	}
	analyzer.Reset()
}

// source: tests/test_base_smart_turn_buffer.py
func TestNativeSmartTurnONNXEmbeddedAndExternal(t *testing.T) {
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

	// External mode: explicit library path (when native cdylib exists) + explicit .onnx path on disk.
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

func TestHTTPSmartTurnAnalyzer(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") != "Bearer test-key" {
				t.Fatalf("unexpected Authorization header: %q", r.Header.Get("Authorization"))
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader([]byte(`{"prediction":1,"probability":0.88}`))),
			}, nil
		}),
	}
	httpAn := smartturn.NewHTTPAnalyzer(smartturn.HTTPConfig{
		Endpoint:   "http://smartturn.internal/predict",
		APIKey:     "test-key",
		Threshold:  0.5,
		HTTPClient: client,
	})
	httpAn.AppendAudio(make([]byte, 3200), 8000)
	pred, err := httpAn.PredictEndOfTurn(t.Context())
	if err != nil {
		t.Fatalf("HTTPAnalyzer PredictEndOfTurn: %v", err)
	}
	if !pred.Complete || math.Abs(pred.Probability-0.88) > 1e-6 {
		t.Fatalf("unexpected HTTP prediction: %+v", pred)
	}
	httpAn.Reset()
}
