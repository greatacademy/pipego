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
// and Silero VAD (native 8kHz + 16kHz WASM + automatic resampling for arbitrary rates)
// with isolated linear memory.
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
	vad8k       *silero8kRunner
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
	s.vad8k = nil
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

func (s *Session) resampleLocked(ctx context.Context, pcm []byte, inRate, outRate int) ([]byte, error) {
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

// Resample implements audio.Resampler using the Rust rubato sinc resampler.
func (s *Session) Resample(pcm []byte, inRate, outRate int) ([]byte, error) {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resampleLocked(ctx, pcm, inRate, outRate)
}

// Denoise implements audio.Denoiser using Rust nnnoiseless (RNNoise @ 48kHz),
// automatically resampling non-48kHz input to 48kHz and back to sampleRate.
func (s *Session) Denoise(pcm []byte, sampleRate int) ([]byte, error) {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(pcm) == 0 {
		return nil, nil
	}
	if s.denHandle == 0 {
		res, err := s.fnDenNew.Call(ctx)
		if err != nil {
			return nil, fmt.Errorf("dsp_denoiser_new: %w", err)
		}
		s.denHandle = res[0]
	}
	work := pcm
	if sampleRate > 0 && sampleRate != 48000 {
		var err error
		work, err = s.resampleLocked(ctx, pcm, sampleRate, 48000)
		if err != nil {
			return nil, err
		}
	}
	ptr, err := s.writeBytes(ctx, work)
	if err != nil {
		return nil, err
	}
	res, callErr := s.fnDenProc.Call(ctx, s.denHandle, ptr, uint64(len(work)))
	_, _ = s.fnFree.Call(ctx, ptr, uint64(len(work)))
	if callErr != nil {
		return nil, fmt.Errorf("dsp_denoiser_process: %w", callErr)
	}
	denoised, err := s.readAndFreePacked(ctx, res[0])
	if err != nil {
		return nil, err
	}
	if sampleRate > 0 && sampleRate != 48000 {
		return s.resampleLocked(ctx, denoised, 48000, sampleRate)
	}
	return denoised, nil
}

// InitSileroVAD initializes both the 16kHz WASM and 8kHz native Silero VAD v5 models.
func (s *Session) InitSileroVAD(ctx context.Context) error {
	return s.InitSileroVADFromBytes(ctx, defaultSileroModel)
}

// InitSileroVADFromBytes initializes Silero VAD (8kHz + 16kHz) from custom ONNX model bytes.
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

	if w8k, err := parseSilero8kWeights(modelBytes); err == nil {
		s.vad8k = newSilero8kRunner(w8k)
	}
	return nil
}

// ResetSileroVAD resets both the 8kHz and 16kHz Silero VAD recurrent LSTM hidden states.
func (s *Session) ResetSileroVAD(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.vadHandle != 0 {
		_, _ = s.fnVadReset.Call(ctx, s.vadHandle)
	}
	if s.vad8k != nil {
		s.vad8k.reset()
	}
}

// VoiceConfidence implements audio.VADAnalyzer using Silero VAD v5:
//   - sampleRate == 8000: runs the dedicated 8kHz Silero VAD branch directly (zero resampling)
//   - sampleRate <= 0 or sampleRate == 16000: runs the 16kHz Rust WASM Silero VAD branch
//   - any other sampleRate (e.g. 24000, 48000): resamples to 16000 Hz first via rubato sinc
func (s *Session) VoiceConfidence(ctx context.Context, pcm []byte, sampleRate int) (float64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.vadHandle == 0 {
		return 0, errors.New("silero VAD not initialized; call InitSileroVAD first")
	}
	if len(pcm) < 2 {
		return 0, nil
	}
	if sampleRate == 8000 && s.vad8k != nil {
		return float64(s.vad8k.processPCM16(pcm)), nil
	}
	work := pcm
	if sampleRate > 0 && sampleRate != 16000 {
		var err error
		work, err = s.resampleLocked(ctx, pcm, sampleRate, 16000)
		if err != nil {
			return 0, err
		}
	}
	ptr, err := s.writeBytes(ctx, work)
	if err != nil {
		return 0, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(work))) }()

	res, err := s.fnVadProc.Call(ctx, s.vadHandle, ptr, uint64(len(work)))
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
