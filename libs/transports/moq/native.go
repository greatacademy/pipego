package moq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/ebitengine/purego"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const (
	// EnvLibraryPath overrides the path to libpipego_moq.{dylib,so}.
	EnvLibraryPath = "PIPEGO_MOQ_LIB_PATH"

	// DefaultMaxOutputBuffer caps how far ahead of real-time the producer may
	// publish audio onto MoQ (25s < the 30s browser audio-buffer drop ceiling).
	DefaultMaxOutputBuffer = 25 * time.Second

	nativeExpectedABI  = 1
	nativeEventAudio   = 1
	nativeEventControl = 2
)

// NativeConfig configures a standard MoQ-Lite / IETF MoQ + Hang transport
// backed by the Rust moq-net + hang + moq-tokio shared library via purego.
type NativeConfig struct {
	// RelayURL is the MoQ relay URL (https://, http://, moqt://, ws://, wss://,
	// tcp://, tls://) or empty / "loopback://" for in-process origin loopback.
	RelayURL string
	// Namespace is the broadcast path prefix (default "pipego").
	Namespace string
	// BotID is the local publisher broadcast ID (default "bot").
	BotID string
	// ClientID is the remote peer broadcast ID to subscribe to (default "client").
	ClientID string
	// SampleRate is the audio sample rate advertised in catalog.json (default 48000).
	SampleRate int
	// Channels is the audio channel count advertised in catalog.json (default 1).
	Channels int
	// Codec optionally encodes/decodes PCM16 <-> Opus (or another codec) on audio/data.
	Codec audio.AudioCodec
	// MaxOutputBuffer bounds producer lookahead ahead of wall-clock playout
	// (default DefaultMaxOutputBuffer = 25s).
	MaxOutputBuffer time.Duration
	// LibraryPath explicitly locates libpipego_moq.{dylib,so}, overriding PIPEGO_MOQ_LIB_PATH.
	LibraryPath string
}

type nativeSymbols struct {
	abiVersion        func() uint32
	sessionNew        func(cfgPtr *byte, cfgLen uintptr) uintptr
	sessionFree       func(handle uintptr)
	catalogJSON       func(handle uintptr, bufPtr *byte, bufCap uintptr) int32
	publishAudio      func(handle uintptr, ptsUs uint64, dataPtr *byte, dataLen uintptr) int32
	nextGroup         func(handle uintptr) uint64
	publishTranscript func(handle uintptr, jsonPtr *byte, jsonLen uintptr) int32
	pollEvent         func(handle uintptr, kindOut *uint8, metaOut *uint64, bufPtr *byte, bufCap uintptr, timeoutMs uint32) int32
}

type nativeSessionConfigWire struct {
	RelayURL   string `json:"relayUrl"`
	Namespace  string `json:"namespace"`
	BotID      string `json:"botId"`
	ClientID   string `json:"clientId"`
	SampleRate uint32 `json:"sampleRate"`
	Channels   uint32 `json:"channels"`
}

// NativeTransport bridges a standard MoQ-Lite / Hang broadcast pair
// (<namespace>/<botId> <-> <namespace>/<clientId>) into PipeGo's Input() and
// paced Output() pipeline processors with zero CGO.
type NativeTransport struct {
	cfg     NativeConfig
	syms    nativeSymbols
	handle  uintptr
	libPath string
	catalog string

	inProc *pipeline.BaseProcessor
	outTr  *pipeline.BaseOutputTransport

	stateMu      sync.Mutex
	closed       bool
	pollCancel   context.CancelFunc
	pollDone     chan struct{}
	audioPtsUs   atomic.Uint64
	leadMu       sync.Mutex
	leadAnchor   time.Time
	leadDuration time.Duration
}

// NewNativeTransport loads libpipego_moq.{dylib,so} via purego and initializes
// a MoQ-Lite / Hang session advertising catalog.json, audio/data, and transcript.json.z.
func NewNativeTransport(cfg NativeConfig) (*NativeTransport, error) {
	if cfg.Namespace == "" {
		cfg.Namespace = "pipego"
	}
	if cfg.BotID == "" {
		cfg.BotID = "bot"
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "client"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 48000
		if cfg.Codec != nil {
			cfg.SampleRate = cfg.Codec.SampleRate()
		}
	}
	if cfg.Channels <= 0 {
		cfg.Channels = 1
	}
	if cfg.MaxOutputBuffer <= 0 {
		cfg.MaxOutputBuffer = DefaultMaxOutputBuffer
	}

	libPath, err := resolveNativeLibraryPath(cfg.LibraryPath)
	if err != nil {
		return nil, err
	}
	syms, err := loadNativeSymbols(libPath)
	if err != nil {
		return nil, err
	}
	if ver := syms.abiVersion(); ver != nativeExpectedABI {
		return nil, fmt.Errorf("pipego-moq ABI mismatch: got %d, want %d", ver, nativeExpectedABI)
	}

	wireCfg, err := json.Marshal(nativeSessionConfigWire{
		RelayURL:   cfg.RelayURL,
		Namespace:  cfg.Namespace,
		BotID:      cfg.BotID,
		ClientID:   cfg.ClientID,
		SampleRate: uint32(cfg.SampleRate),
		Channels:   uint32(cfg.Channels),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal moq native config: %w", err)
	}

	handle := syms.sessionNew(unsafe.SliceData(wireCfg), uintptr(len(wireCfg)))
	runtime.KeepAlive(wireCfg)
	if handle == 0 {
		return nil, fmt.Errorf("initialize native moq session failed (relay=%q)", cfg.RelayURL)
	}

	catBuf := make([]byte, 16*1024)
	catLen := syms.catalogJSON(handle, unsafe.SliceData(catBuf), uintptr(len(catBuf)))
	runtime.KeepAlive(catBuf)
	if catLen < 0 {
		syms.sessionFree(handle)
		return nil, errors.New("read native moq catalog.json failed")
	}

	t := &NativeTransport{
		cfg:     cfg,
		syms:    syms,
		handle:  handle,
		libPath: libPath,
		catalog: string(catBuf[:catLen]),
	}
	t.inProc = pipeline.NewBaseProcessor("MoQNativeInput", func(ctx context.Context, f frames.Frame, dir pipeline.Direction) error {
		return t.inProc.PushFrame(ctx, f, dir)
	})
	t.outTr = pipeline.NewBaseOutputTransport("MoQNativeOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.SampleRate,
		NumChannels:   cfg.Channels,
		ChunkDuration: 20 * time.Millisecond,
		WriteAudio:    t.writeAudio,
		WriteMessage:  t.writeTranscript,
	})
	return t, nil
}

// Input returns the MoQ-Lite / Hang input processor.
func (t *NativeTransport) Input() pipeline.Processor { return t.inProc }

// Output returns the paced MoQ-Lite / Hang output processor.
func (t *NativeTransport) Output() *pipeline.BaseOutputTransport { return t.outTr }

// CatalogJSON returns the standard hang::Catalog JSON document advertised on catalog.json.
func (t *NativeTransport) CatalogJSON() string { return t.catalog }

// LibraryPath returns the resolved filesystem path of the loaded libpipego_moq library.
func (t *NativeTransport) LibraryPath() string { return t.libPath }

// NextGroup closes the active Hang audio group and advances to a fresh MoQ group
// (for example on utterance boundaries or barge-in).
func (t *NativeTransport) NextGroup() uint64 {
	t.stateMu.Lock()
	if t.closed || t.handle == 0 {
		t.stateMu.Unlock()
		return 0
	}
	group := t.syms.nextGroup(t.handle)
	t.stateMu.Unlock()

	t.leadMu.Lock()
	t.leadAnchor = time.Time{}
	t.leadDuration = 0
	t.leadMu.Unlock()
	return group
}

// PublishAudio writes one audio chunk onto the Hang audio/data track while
// enforcing the producer MaxOutputBuffer cap.
func (t *NativeTransport) PublishAudio(ctx context.Context, pcm []byte, sampleRate, numChannels int) error {
	return t.writeAudio(ctx, pcm, sampleRate, numChannels)
}

// PublishTranscript appends one RTVI / JSON record onto transcript.json.z.
func (t *NativeTransport) PublishTranscript(payload any) error {
	return t.writeTranscript(context.Background(), payload, false)
}

// Start begins polling inbound audio/data and transcript.json.z events from the
// Rust moq-net session and pushing InputAudioRawFrame / TransportMessageFrame
// downstream on Input() until ctx is cancelled or Close is called.
func (t *NativeTransport) Start(ctx context.Context) error {
	t.stateMu.Lock()
	if t.closed {
		t.stateMu.Unlock()
		return errors.New("moq native transport is closed")
	}
	if t.pollDone != nil {
		t.stateMu.Unlock()
		return nil
	}
	pollCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	t.pollCancel = cancel
	t.pollDone = done
	t.stateMu.Unlock()

	go t.pollLoop(pollCtx, done)
	return nil
}

// Close stops inbound polling and frees the underlying Rust MoQ session handle.
func (t *NativeTransport) Close() error {
	t.stateMu.Lock()
	if t.closed {
		t.stateMu.Unlock()
		return nil
	}
	t.closed = true
	cancel := t.pollCancel
	done := t.pollDone
	handle := t.handle
	t.handle = 0
	t.stateMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if handle != 0 {
		t.syms.sessionFree(handle)
	}
	return nil
}

func (t *NativeTransport) pollLoop(ctx context.Context, done chan struct{}) {
	defer close(done)

	buf := make([]byte, 256*1024)
	for {
		if ctx.Err() != nil {
			return
		}

		t.stateMu.Lock()
		if t.closed || t.handle == 0 {
			t.stateMu.Unlock()
			return
		}
		handle := t.handle
		t.stateMu.Unlock()

		var kind uint8
		var meta uint64
		n := t.syms.pollEvent(handle, &kind, &meta, unsafe.SliceData(buf), uintptr(len(buf)), 25)
		runtime.KeepAlive(buf)
		if n < 0 {
			return
		}
		if n == 0 && kind == 0 {
			continue
		}

		payload := make([]byte, n)
		copy(payload, buf[:n])

		switch kind {
		case nativeEventAudio:
			pcm := payload
			sr := t.cfg.SampleRate
			if t.cfg.Codec != nil {
				decoded, err := t.cfg.Codec.Decode(payload)
				if err != nil {
					continue
				}
				pcm = decoded
				sr = t.cfg.Codec.SampleRate()
			}
			_ = t.inProc.PushFrame(ctx, frames.NewInputAudioRawFrame(pcm, sr, t.cfg.Channels), pipeline.Downstream)
		case nativeEventControl:
			var msg any
			if json.Unmarshal(payload, &msg) == nil {
				_ = t.inProc.PushFrame(ctx, frames.NewTransportMessageFrame(msg), pipeline.Downstream)
			}
		}
	}
}

func (t *NativeTransport) waitForBufferBudget(ctx context.Context, chunkDur time.Duration) error {
	if chunkDur <= 0 || t.cfg.MaxOutputBuffer <= 0 {
		return nil
	}
	t.leadMu.Lock()
	now := time.Now()
	if t.leadAnchor.IsZero() {
		t.leadAnchor = now
		t.leadDuration = 0
	}
	lead := t.leadDuration - now.Sub(t.leadAnchor)
	if lead < 0 {
		t.leadAnchor = now
		t.leadDuration = 0
		lead = 0
	}
	var wait time.Duration
	if lead+chunkDur > t.cfg.MaxOutputBuffer {
		wait = (lead + chunkDur) - t.cfg.MaxOutputBuffer
	}
	t.leadDuration += chunkDur
	t.leadMu.Unlock()

	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (t *NativeTransport) writeAudio(ctx context.Context, pcm []byte, sampleRate, numChannels int) error {
	if sampleRate <= 0 {
		sampleRate = t.cfg.SampleRate
	}
	if numChannels <= 0 {
		numChannels = t.cfg.Channels
	}
	bytesPerSec := sampleRate * numChannels * 2
	var chunkDur time.Duration
	if bytesPerSec > 0 && len(pcm) > 0 {
		chunkDur = time.Duration(int64(len(pcm))*int64(time.Second)) / time.Duration(bytesPerSec)
	}
	if err := t.waitForBufferBudget(ctx, chunkDur); err != nil {
		return err
	}

	payload := pcm
	if t.cfg.Codec != nil {
		var err error
		payload, err = t.cfg.Codec.Encode(pcm)
		if err != nil {
			return err
		}
	}

	deltaUs := uint64(chunkDur.Microseconds())
	if deltaUs == 0 {
		deltaUs = 20_000
	}
	ptsUs := t.audioPtsUs.Add(deltaUs)

	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return errors.New("moq native transport is closed")
	}
	var dataPtr *byte
	if len(payload) > 0 {
		dataPtr = unsafe.SliceData(payload)
	}
	rc := t.syms.publishAudio(t.handle, ptsUs, dataPtr, uintptr(len(payload)))
	runtime.KeepAlive(payload)
	if rc != 0 {
		return errors.New("moq native publish audio failed")
	}
	return nil
}

func (t *NativeTransport) writeTranscript(_ context.Context, payload any, _ bool) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal transcript message: %w", err)
	}

	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return errors.New("moq native transport is closed")
	}
	var ptr *byte
	if len(raw) > 0 {
		ptr = unsafe.SliceData(raw)
	}
	rc := t.syms.publishTranscript(t.handle, ptr, uintptr(len(raw)))
	runtime.KeepAlive(raw)
	if rc != 0 {
		return errors.New("moq native publish transcript failed")
	}
	return nil
}

func resolveNativeLibraryPath(explicit string) (string, error) {
	if explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			return "", fmt.Errorf("moq native library %q: %w", explicit, err)
		}
		return explicit, nil
	}
	if envPath := os.Getenv(EnvLibraryPath); envPath != "" {
		if _, err := os.Stat(envPath); err != nil {
			return "", fmt.Errorf("%s=%q: %w", EnvLibraryPath, envPath, err)
		}
		return envPath, nil
	}

	libName := "libpipego_moq.so"
	if runtime.GOOS == "darwin" {
		libName = "libpipego_moq.dylib"
	}

	candidates := []string{
		filepath.Join("rust", "target", "release", libName),
		filepath.Join("rust", "target", "debug", libName),
		filepath.Join("libs", "transports", "moq", "rust", "target", "release", libName),
		filepath.Join("libs", "transports", "moq", "rust", "target", "debug", libName),
	}
	if _, srcFile, _, ok := runtime.Caller(0); ok {
		dir := filepath.Dir(srcFile)
		candidates = append(candidates,
			filepath.Join(dir, "rust", "target", "release", libName),
			filepath.Join(dir, "rust", "target", "debug", libName),
		)
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	return "", fmt.Errorf("pipego-moq native library %q not found (build libs/transports/moq/rust or set %s)", libName, EnvLibraryPath)
}

func loadNativeSymbols(libPath string) (nativeSymbols, error) {
	handle, err := purego.Dlopen(libPath, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return nativeSymbols{}, fmt.Errorf("dlopen moq native library %q: %w", libPath, err)
	}
	var syms nativeSymbols
	purego.RegisterLibFunc(&syms.abiVersion, handle, "pipego_moq_abi_version")
	purego.RegisterLibFunc(&syms.sessionNew, handle, "pipego_moq_session_new")
	purego.RegisterLibFunc(&syms.sessionFree, handle, "pipego_moq_session_free")
	purego.RegisterLibFunc(&syms.catalogJSON, handle, "pipego_moq_catalog_json")
	purego.RegisterLibFunc(&syms.publishAudio, handle, "pipego_moq_publish_audio")
	purego.RegisterLibFunc(&syms.nextGroup, handle, "pipego_moq_next_group")
	purego.RegisterLibFunc(&syms.publishTranscript, handle, "pipego_moq_publish_transcript")
	purego.RegisterLibFunc(&syms.pollEvent, handle, "pipego_moq_poll_event")
	return syms, nil
}
