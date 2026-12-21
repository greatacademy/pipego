package dsp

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
)

//go:embed dsp.wasm
var dspWASM []byte

//go:embed silero_vad.onnx
var defaultSileroModel []byte

// Runtime owns a compiled wazero WASM module for PipeGo's Rust DSP kernel.
type Runtime struct {
	rt       wazero.Runtime
	compiled wazero.CompiledModule
}

// NewRuntime compiles the embedded Rust DSP WASM module once for reuse across sessions.
func NewRuntime(ctx context.Context) (*Runtime, error) {
	rt := wazero.NewRuntime(ctx)
	compiled, err := rt.CompileModule(ctx, dspWASM)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("compile dsp.wasm: %w", err)
	}
	return &Runtime{rt: rt, compiled: compiled}, nil
}

// Close releases the underlying wazero runtime.
func (r *Runtime) Close(ctx context.Context) error {
	return r.rt.Close(ctx)
}

// Session is a per-call WASM instance providing resampling, RNNoise denoising,
// and Silero VAD with isolated linear memory.
type Session struct {
	mu  sync.Mutex
	mod api.Module

	fnAlloc     api.Function
	fnFree      api.Function
	fnResample  api.Function
	fnDenNew    api.Function
	fnDenFree   api.Function
	fnDenProc   api.Function
	fnVadNew    api.Function
	fnVadReset  api.Function
	fnVadFree   api.Function
	fnVadProc   api.Function
	denHandle   uint64
	vadHandle   uint64
	initialized bool
}

// NewSession instantiates an isolated DSP session from r.
func (r *Runtime) NewSession(ctx context.Context) (*Session, error) {
	mod, err := r.rt.InstantiateModule(ctx, r.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, fmt.Errorf("instantiate dsp module: %w", err)
	}
	s := &Session{
		mod:         mod,
		fnAlloc:     mod.ExportedFunction("dsp_alloc"),
		fnFree:      mod.ExportedFunction("dsp_free"),
		fnResample:  mod.ExportedFunction("dsp_resample_pcm16"),
		fnDenNew:    mod.ExportedFunction("dsp_denoiser_new"),
		fnDenFree:   mod.ExportedFunction("dsp_denoiser_free"),
		fnDenProc:   mod.ExportedFunction("dsp_denoiser_process"),
		fnVadNew:    mod.ExportedFunction("dsp_vad_new"),
		fnVadReset:  mod.ExportedFunction("dsp_vad_reset"),
		fnVadFree:   mod.ExportedFunction("dsp_vad_free"),
		fnVadProc:   mod.ExportedFunction("dsp_vad_process"),
		initialized: true,
	}
	return s, nil
}

// Close releases all handles and closes the WASM instance.
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.initialized {
		return nil
	}
	if s.denHandle != 0 {
		_, _ = s.fnDenFree.Call(ctx, s.denHandle)
		s.denHandle = 0
	}
	if s.vadHandle != 0 {
		_, _ = s.fnVadFree.Call(ctx, s.vadHandle)
		s.vadHandle = 0
	}
	s.initialized = false
	return s.mod.Close(ctx)
}

func (s *Session) writeBytes(ctx context.Context, data []byte) (uint64, error) {
	res, err := s.fnAlloc.Call(ctx, uint64(len(data)))
	if err != nil {
		return 0, err
	}
	ptr := res[0]
	if ptr == 0 && len(data) > 0 {
		return 0, errors.New("wasm allocation returned null")
	}
	if len(data) > 0 && !s.mod.Memory().Write(uint32(ptr), data) {
		_, _ = s.fnFree.Call(ctx, ptr, uint64(len(data)))
		return 0, errors.New("wasm memory write out of range")
	}
	return ptr, nil
}

func (s *Session) readAndFreePacked(ctx context.Context, packed uint64) ([]byte, error) {
	if packed == 0 {
		return nil, errors.New("dsp wasm call returned error")
	}
	ptr := uint32(packed >> 32)
	length := uint32(packed & 0xFFFFFFFF)
	raw, ok := s.mod.Memory().Read(ptr, length)
	if !ok {
		return nil, errors.New("wasm memory read out of range")
	}
	out := make([]byte, len(raw))
	copy(out, raw)
	_, _ = s.fnFree.Call(ctx, uint64(ptr), uint64(length))
	return out, nil
}

// Resample implements audio.Resampler using the Rust rubato sinc resampler.
func (s *Session) Resample(pcm []byte, inRate, outRate int) ([]byte, error) {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(pcm) == 0 || inRate == outRate {
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		return cp, nil
	}
	ptr, err := s.writeBytes(ctx, pcm)
	if err != nil {
		return nil, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(pcm))) }()

	res, err := s.fnResample.Call(ctx, ptr, uint64(len(pcm)), uint64(inRate), uint64(outRate))
	if err != nil {
		return nil, fmt.Errorf("dsp_resample_pcm16: %w", err)
	}
	return s.readAndFreePacked(ctx, res[0])
}

// Denoise implements audio.Denoiser using Rust nnnoiseless (RNNoise @ 48kHz).
func (s *Session) Denoise(pcm []byte, _ int) ([]byte, error) {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denHandle == 0 {
		res, err := s.fnDenNew.Call(ctx)
		if err != nil {
			return nil, fmt.Errorf("dsp_denoiser_new: %w", err)
		}
		s.denHandle = res[0]
	}
	ptr, err := s.writeBytes(ctx, pcm)
	if err != nil {
		return nil, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(pcm))) }()

	res, err := s.fnDenProc.Call(ctx, s.denHandle, ptr, uint64(len(pcm)))
	if err != nil {
		return nil, fmt.Errorf("dsp_denoiser_process: %w", err)
	}
	return s.readAndFreePacked(ctx, res[0])
}

// InitSileroVAD initializes the embedded Silero VAD ONNX model inside the WASM session.
func (s *Session) InitSileroVAD(ctx context.Context) error {
	return s.InitSileroVADFromBytes(ctx, defaultSileroModel)
}

// InitSileroVADFromBytes initializes Silero VAD from custom ONNX model bytes.
func (s *Session) InitSileroVADFromBytes(ctx context.Context, modelBytes []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.vadHandle != 0 {
		_, _ = s.fnVadFree.Call(ctx, s.vadHandle)
		s.vadHandle = 0
	}
	ptr, err := s.writeBytes(ctx, modelBytes)
	if err != nil {
		return err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(modelBytes))) }()

	res, err := s.fnVadNew.Call(ctx, ptr, uint64(len(modelBytes)))
	if err != nil {
		return fmt.Errorf("dsp_vad_new: %w", err)
	}
	if res[0] == 0 {
		return errors.New("failed to initialize Silero VAD model in WASM")
	}
	s.vadHandle = res[0]
	return nil
}

// VoiceConfidence implements audio.VADAnalyzer using Silero VAD in WASM.
func (s *Session) VoiceConfidence(ctx context.Context, pcm []byte, _ int) (float64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.vadHandle == 0 {
		return 0, errors.New("silero VAD not initialized; call InitSileroVAD first")
	}
	ptr, err := s.writeBytes(ctx, pcm)
	if err != nil {
		return 0, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(pcm))) }()

	res, err := s.fnVadProc.Call(ctx, s.vadHandle, ptr, uint64(len(pcm)))
	if err != nil {
		return 0, fmt.Errorf("dsp_vad_process: %w", err)
	}
	prob := float64(math.Float32frombits(uint32(res[0])))
	if prob < 0 {
		return 0, errors.New("silero VAD inference failed")
	}
	return prob, nil
}

// Compile-time interface assertions.
var (
	_ audio.Resampler   = (*Session)(nil)
	_ audio.Denoiser    = (*Session)(nil)
	_ audio.VADAnalyzer = (*Session)(nil)
)
