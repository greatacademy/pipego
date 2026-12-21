package smartturn

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/turns"
)

const (
	// EnvLibraryPath overrides the path to libpipego_smartturn.{so,dylib}.
	EnvLibraryPath = "PIPEGO_SMARTTURN_LIB_PATH"
	// EnvModelPath overrides the path to smart-turn-v3.2-cpu.onnx.
	EnvModelPath = "PIPEGO_SMARTTURN_MODEL_PATH"
	// EnvCacheDir overrides the directory used when extracting an embedded native library.
	EnvCacheDir = "PIPEGO_NATIVE_CACHE_DIR"
)

// NativeOption configures NewNativeRuntime.
type NativeOption func(*nativeConfig)

type nativeConfig struct {
	libraryPath  string
	modelPath    string
	modelBytes   []byte
	cacheDir     string
	intraThreads int
}

// WithLibraryPath loads libpipego_smartturn.{so,dylib} directly from path, bypassing embedded bytes.
func WithLibraryPath(path string) NativeOption {
	return func(c *nativeConfig) { c.libraryPath = path }
}

// WithModelPath loads smart-turn-v3.2-cpu.onnx from disk via ORT commit_from_file.
func WithModelPath(path string) NativeOption {
	return func(c *nativeConfig) { c.modelPath = path }
}

// WithModelBytes loads the ONNX model directly from memory via ORT commit_from_memory.
func WithModelBytes(b []byte) NativeOption {
	return func(c *nativeConfig) { c.modelBytes = b }
}

// WithCacheDir sets the directory used when extracting an embedded native library.
func WithCacheDir(dir string) NativeOption {
	return func(c *nativeConfig) { c.cacheDir = dir }
}

// WithIntraThreads sets ONNX Runtime intra-op CPU thread count (default 1).
func WithIntraThreads(n int) NativeOption {
	return func(c *nativeConfig) { c.intraThreads = n }
}

type nativeSymbols struct {
	stNew               func() uintptr
	stFreeHandle        func(uintptr)
	stAppend            func(uintptr, *byte, uintptr)
	stReset             func(uintptr)
	stEngineNewFromMem  func(*byte, uintptr, int32) uintptr
	stEngineNewFromFile func(*byte, uintptr, int32) uintptr
	stEngineFree        func(uintptr)
	stEnginePredict     func(uintptr, uintptr) float32
}

// NativeRuntime holds a purego-loaded Rust ONNX Runtime SmartTurn v3.2 engine.
// A single NativeRuntime can be shared across many concurrent sessions via NewAnalyzer.
type NativeRuntime struct {
	mu      sync.Mutex
	syms    nativeSymbols
	engine  uintptr
	libPath string
}

// NewNativeRuntime loads the Rust ONNX Runtime cdylib (zero CGO via purego) and
// initializes the SmartTurn v3.2 model.
//
// Resolution order:
//   - Library: WithLibraryPath -> PIPEGO_SMARTTURN_LIB_PATH -> embedded cdylib (extracted & cached by SHA256).
//   - Model:   WithModelPath -> PIPEGO_SMARTTURN_MODEL_PATH -> WithModelBytes -> embedded smart-turn-v3.2-cpu.onnx (in-memory).
func NewNativeRuntime(opts ...NativeOption) (*NativeRuntime, error) {
	cfg := nativeConfig{
		libraryPath:  os.Getenv(EnvLibraryPath),
		modelPath:    os.Getenv(EnvModelPath),
		cacheDir:     os.Getenv(EnvCacheDir),
		intraThreads: 1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.intraThreads <= 0 {
		cfg.intraThreads = 1
	}

	libPath, err := resolveLibraryPath(cfg.libraryPath, cfg.cacheDir)
	if err != nil {
		return nil, err
	}

	handle, err := purego.Dlopen(libPath, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return nil, fmt.Errorf("dlopen smartturn library %q: %w", libPath, err)
	}

	var syms nativeSymbols
	purego.RegisterLibFunc(&syms.stNew, handle, "st_new")
	purego.RegisterLibFunc(&syms.stFreeHandle, handle, "st_free_handle")
	purego.RegisterLibFunc(&syms.stAppend, handle, "st_append")
	purego.RegisterLibFunc(&syms.stReset, handle, "st_reset")
	purego.RegisterLibFunc(&syms.stEngineNewFromMem, handle, "st_engine_new_from_memory")
	purego.RegisterLibFunc(&syms.stEngineNewFromFile, handle, "st_engine_new_from_file")
	purego.RegisterLibFunc(&syms.stEngineFree, handle, "st_engine_free")
	purego.RegisterLibFunc(&syms.stEnginePredict, handle, "st_engine_predict")

	var eng uintptr
	switch {
	case cfg.modelPath != "":
		pathBytes := []byte(cfg.modelPath)
		eng = syms.stEngineNewFromFile(unsafe.SliceData(pathBytes), uintptr(len(pathBytes)), int32(cfg.intraThreads))
		runtime.KeepAlive(pathBytes)
		if eng == 0 {
			return nil, fmt.Errorf("load smartturn onnx model from file %q failed", cfg.modelPath)
		}
	case len(cfg.modelBytes) > 0:
		eng = syms.stEngineNewFromMem(unsafe.SliceData(cfg.modelBytes), uintptr(len(cfg.modelBytes)), int32(cfg.intraThreads))
		runtime.KeepAlive(cfg.modelBytes)
		if eng == 0 {
			return nil, errors.New("load smartturn onnx model from provided bytes failed")
		}
	case len(embeddedModelBytes) > 0:
		eng = syms.stEngineNewFromMem(unsafe.SliceData(embeddedModelBytes), uintptr(len(embeddedModelBytes)), int32(cfg.intraThreads))
		runtime.KeepAlive(embeddedModelBytes)
		if eng == 0 {
			return nil, errors.New("load embedded smartturn onnx model from memory failed")
		}
	default:
		return nil, fmt.Errorf("no smartturn ONNX model configured (set %s or build without -tags smartturn_external)", EnvModelPath)
	}

	return &NativeRuntime{
		syms:    syms,
		engine:  eng,
		libPath: libPath,
	}, nil
}

// LibraryPath returns the resolved filesystem path of the loaded native library.
func (r *NativeRuntime) LibraryPath() string {
	return r.libPath
}

// Close releases the underlying ONNX Runtime session.
func (r *NativeRuntime) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.engine != 0 {
		r.syms.stEngineFree(r.engine)
		r.engine = 0
	}
	return nil
}

// NativeAnalyzer implements turns.TurnAnalyzer using the native Rust ONNX Runtime engine.
type NativeAnalyzer struct {
	rt        *NativeRuntime
	mu        sync.Mutex
	bufHandle uintptr
	threshold float64
	resampler audio.Resampler
}

// NewAnalyzer creates a per-session NativeAnalyzer sharing r's ONNX Runtime session.
func (r *NativeRuntime) NewAnalyzer(threshold float64, resampler audio.Resampler) (*NativeAnalyzer, error) {
	if threshold <= 0 {
		threshold = 0.5
	}
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	r.mu.Lock()
	if r.engine == 0 {
		r.mu.Unlock()
		return nil, errors.New("smartturn native runtime closed")
	}
	h := r.syms.stNew()
	r.mu.Unlock()
	if h == 0 {
		return nil, errors.New("failed to allocate smartturn audio buffer")
	}
	return &NativeAnalyzer{
		rt:        r,
		bufHandle: h,
		threshold: threshold,
		resampler: resampler,
	}, nil
}

// Close frees the session audio buffer.
func (a *NativeAnalyzer) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bufHandle != 0 {
		a.rt.syms.stFreeHandle(a.bufHandle)
		a.bufHandle = 0
	}
	return nil
}

// AppendAudio resamples pcm to 16kHz if needed and appends it to the 8-second sliding buffer.
func (a *NativeAnalyzer) AppendAudio(pcm []byte, sampleRate int) {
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
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bufHandle == 0 {
		return
	}
	a.rt.syms.stAppend(a.bufHandle, unsafe.SliceData(pcm), uintptr(len(pcm)))
	runtime.KeepAlive(pcm)
}

// Reset clears the buffered turn audio.
func (a *NativeAnalyzer) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bufHandle != 0 {
		a.rt.syms.stReset(a.bufHandle)
	}
}

// PredictEndOfTurn runs Whisper Log-Mel + SmartTurn v3.2 ONNX inference on the buffered audio.
func (a *NativeAnalyzer) PredictEndOfTurn(_ context.Context) (turns.TurnPrediction, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.bufHandle == 0 {
		return turns.TurnPrediction{}, errors.New("smartturn analyzer closed")
	}
	a.rt.mu.Lock()
	eng := a.rt.engine
	a.rt.mu.Unlock()
	if eng == 0 {
		return turns.TurnPrediction{}, errors.New("smartturn native runtime closed")
	}
	prob := float64(a.rt.syms.stEnginePredict(eng, a.bufHandle))
	if prob < 0 {
		return turns.TurnPrediction{}, errors.New("smartturn onnx inference failed")
	}
	return turns.TurnPrediction{
		Complete:    prob >= a.threshold,
		Probability: prob,
	}, nil
}

func resolveLibraryPath(explicitPath, cacheDir string) (string, error) {
	if explicitPath != "" {
		return explicitPath, nil
	}
	if len(embeddedLibBytes) == 0 {
		return "", fmt.Errorf("no embedded smartturn native library for %s/%s (set %s)", runtime.GOOS, runtime.GOARCH, EnvLibraryPath)
	}
	if cacheDir == "" {
		if uc, err := os.UserCacheDir(); err == nil && uc != "" {
			cacheDir = filepath.Join(uc, "pipego", "native")
		} else {
			cacheDir = filepath.Join(os.TempDir(), "pipego-native")
		}
	}
	sum := sha256.Sum256(embeddedLibBytes)
	dir := filepath.Join(cacheDir, hex.EncodeToString(sum[:8]))
	target := filepath.Join(dir, embeddedLibFileName)

	if fi, err := os.Stat(target); err == nil && fi.Size() == int64(len(embeddedLibBytes)) {
		return target, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create smartturn cache dir: %w", err)
	}
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, embeddedLibBytes, 0o755); err != nil {
		return "", fmt.Errorf("write embedded smartturn library: %w", err)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("install embedded smartturn library: %w", err)
	}
	return target, nil
}

var _ turns.TurnAnalyzer = (*NativeAnalyzer)(nil)
