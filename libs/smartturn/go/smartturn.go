package smartturn

import (
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/turns"
)

//go:embed smartturn.wasm
var smartturnWASM []byte

// Runtime compiles the embedded SmartTurn WASM module once for reuse and pairs it
// with the pure-Go SmartTurn v3.2 ONNX neural evaluator when embedded weights exist.
type Runtime struct {
	rt         wazero.Runtime
	compiled   wazero.CompiledModule
	pureEngine *PureGoEngine
}

// NewRuntime creates a SmartTurn WASM Runtime backed by SmartTurn v3.2 ONNX weights.
func NewRuntime(ctx context.Context) (*Runtime, error) {
	rt := wazero.NewRuntime(ctx)
	compiled, err := rt.CompileModule(ctx, smartturnWASM)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("compile smartturn.wasm: %w", err)
	}
	eng, _ := getEmbeddedPureGoEngine()
	return &Runtime{rt: rt, compiled: compiled, pureEngine: eng}, nil
}

// Close closes the wazero runtime.
func (r *Runtime) Close(ctx context.Context) error { return r.rt.Close(ctx) }

// Analyzer implements turns.TurnAnalyzer backed by the Rust WASM SmartTurn module
// and SmartTurn v3.2 ONNX neural weights.
type Analyzer struct {
	mu         sync.Mutex
	mod        api.Module
	handle     uint64
	threshold  float64
	resampler  audio.Resampler
	pureEngine *PureGoEngine
	samples    []float32

	fnAlloc   api.Function
	fnFree    api.Function
	fnFreeHdl api.Function
	fnAppend  api.Function
	fnReset   api.Function
	fnPredict api.Function
}

// NewAnalyzer instantiates a per-session SmartTurn Analyzer.
func (r *Runtime) NewAnalyzer(ctx context.Context, threshold float64, resampler audio.Resampler) (*Analyzer, error) {
	if threshold <= 0 {
		threshold = 0.5
	}
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	mod, err := r.rt.InstantiateModule(ctx, r.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, fmt.Errorf("instantiate smartturn module: %w", err)
	}
	a := &Analyzer{
		mod:        mod,
		threshold:  threshold,
		resampler:  resampler,
		pureEngine: r.pureEngine,
		fnAlloc:    mod.ExportedFunction("st_alloc"),
		fnFree:     mod.ExportedFunction("st_free"),
		fnFreeHdl:  mod.ExportedFunction("st_free_handle"),
		fnAppend:   mod.ExportedFunction("st_append"),
		fnReset:    mod.ExportedFunction("st_reset"),
		fnPredict:  mod.ExportedFunction("st_predict"),
	}
	res, err := mod.ExportedFunction("st_new").Call(ctx)
	if err != nil {
		_ = mod.Close(ctx)
		return nil, err
	}
	a.handle = res[0]
	return a, nil
}

// Close releases the WASM instance.
func (a *Analyzer) Close(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle != 0 {
		_, _ = a.fnFreeHdl.Call(ctx, a.handle)
		a.handle = 0
	}
	a.samples = nil
	return a.mod.Close(ctx)
}

// AppendAudio resamples pcm to 16kHz if needed and appends it to the SmartTurn buffer.
func (a *Analyzer) AppendAudio(pcm []byte, sampleRate int) {
	if len(pcm) == 0 {
		return
	}
	if sampleRate > 0 && sampleRate != stSampleRate {
		resampled, err := a.resampler.Resample(pcm, sampleRate, stSampleRate)
		if err != nil {
			return
		}
		pcm = resampled
	}
	ctx := context.Background()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle == 0 {
		return
	}
	nSamples := len(pcm) / 2
	for i := range nSamples {
		s := float32(int16(binary.LittleEndian.Uint16(pcm[i*2:]))) / 32768.0
		a.samples = append(a.samples, s)
	}
	if len(a.samples) > stMaxSamples {
		a.samples = append([]float32(nil), a.samples[len(a.samples)-stMaxSamples:]...)
	}

	res, err := a.fnAlloc.Call(ctx, uint64(len(pcm)))
	if err != nil {
		return
	}
	ptr := res[0]
	defer func() { _, _ = a.fnFree.Call(ctx, ptr, uint64(len(pcm))) }()
	if !a.mod.Memory().Write(uint32(ptr), pcm) {
		return
	}
	_, _ = a.fnAppend.Call(ctx, a.handle, ptr, uint64(len(pcm)))
}

// Reset clears the buffered turn audio.
func (a *Analyzer) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.samples = a.samples[:0]
	if a.handle != 0 {
		_, _ = a.fnReset.Call(context.Background(), a.handle)
	}
}

// PredictEndOfTurn evaluates whether the buffered user utterance is complete using
// the SmartTurn v3.2 ONNX neural model (falling back to WASM baseline only if built
// without embedded ONNX weights).
func (a *Analyzer) PredictEndOfTurn(ctx context.Context) (turns.TurnPrediction, error) {
	a.mu.Lock()
	if a.handle == 0 {
		a.mu.Unlock()
		return turns.TurnPrediction{}, errors.New("smartturn analyzer closed")
	}
	eng := a.pureEngine
	var snapshot []float32
	if eng != nil {
		snapshot = append([]float32(nil), a.samples...)
	}
	a.mu.Unlock()

	if eng != nil {
		if len(snapshot) < stNFFT {
			return turns.TurnPrediction{Complete: false, Probability: 0}, nil
		}
		p, err := eng.PredictSamples(snapshot)
		if err == nil {
			prob := float64(p)
			return turns.TurnPrediction{
				Complete:    prob >= a.threshold,
				Probability: prob,
			}, nil
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	res, err := a.fnPredict.Call(ctx, a.handle)
	if err != nil {
		return turns.TurnPrediction{}, err
	}
	prob := float64(math.Float32frombits(uint32(res[0])))
	if prob < 0 {
		return turns.TurnPrediction{}, errors.New("smartturn prediction failed")
	}
	return turns.TurnPrediction{
		Complete:    prob >= a.threshold,
		Probability: prob,
	}, nil
}

var _ turns.TurnAnalyzer = (*Analyzer)(nil)
