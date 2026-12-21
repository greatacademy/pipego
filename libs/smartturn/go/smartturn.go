package smartturn

import (
	"context"
	_ "embed"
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

// Runtime compiles the embedded SmartTurn WASM module once for reuse.
type Runtime struct {
	rt       wazero.Runtime
	compiled wazero.CompiledModule
}

// NewRuntime creates a SmartTurn WASM Runtime.
func NewRuntime(ctx context.Context) (*Runtime, error) {
	rt := wazero.NewRuntime(ctx)
	compiled, err := rt.CompileModule(ctx, smartturnWASM)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("compile smartturn.wasm: %w", err)
	}
	return &Runtime{rt: rt, compiled: compiled}, nil
}

// Close closes the wazero runtime.
func (r *Runtime) Close(ctx context.Context) error { return r.rt.Close(ctx) }

// Analyzer implements turns.TurnAnalyzer backed by the Rust WASM SmartTurn module.
type Analyzer struct {
	mu        sync.Mutex
	mod       api.Module
	handle    uint64
	threshold float64
	resampler audio.Resampler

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
		mod:       mod,
		threshold: threshold,
		resampler: resampler,
		fnAlloc:   mod.ExportedFunction("st_alloc"),
		fnFree:    mod.ExportedFunction("st_free"),
		fnFreeHdl: mod.ExportedFunction("st_free_handle"),
		fnAppend:  mod.ExportedFunction("st_append"),
		fnReset:   mod.ExportedFunction("st_reset"),
		fnPredict: mod.ExportedFunction("st_predict"),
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
	return a.mod.Close(ctx)
}

// AppendAudio resamples pcm to 16kHz if needed and appends it to the SmartTurn buffer.
func (a *Analyzer) AppendAudio(pcm []byte, sampleRate int) {
	if len(pcm) == 0 {
		return
	}
	if sampleRate > 0 && sampleRate != 16000 {
		resampled, err := a.resampler.Resample(pcm, sampleRate, 16000)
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
	if a.handle != 0 {
		_, _ = a.fnReset.Call(context.Background(), a.handle)
	}
}

// PredictEndOfTurn evaluates whether the buffered user utterance is complete.
func (a *Analyzer) PredictEndOfTurn(ctx context.Context) (turns.TurnPrediction, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle == 0 {
		return turns.TurnPrediction{}, errors.New("smartturn analyzer closed")
	}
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
