package text

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

//go:embed text.wasm
var textWASM []byte

// ExpressiveSegment represents either spoken text or an inline expression tag.
type ExpressiveSegment struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

// Runtime owns the compiled wazero WASM module for Pipego's text engine.
type Runtime struct {
	rt       wazero.Runtime
	compiled wazero.CompiledModule
}

// NewRuntime compiles the embedded text.wasm module once for reuse.
func NewRuntime(ctx context.Context) (*Runtime, error) {
	rt := wazero.NewRuntime(ctx)
	compiled, err := rt.CompileModule(ctx, textWASM)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("compile text.wasm: %w", err)
	}
	return &Runtime{rt: rt, compiled: compiled}, nil
}

// Close closes the wazero runtime.
func (r *Runtime) Close(ctx context.Context) error { return r.rt.Close(ctx) }

// Session is an isolated WASM text-processing instance.
type Session struct {
	mu  sync.Mutex
	mod api.Module

	fnAlloc  api.Function
	fnFree   api.Function
	fnSegNew api.Function
	fnSegFre api.Function
	fnSegPsh api.Function
	fnSegFsh api.Function
	fnStrip  api.Function
	fnExpr   api.Function

	segHandle uint64
}

// NewSession instantiates a new text-processing session.
func (r *Runtime) NewSession(ctx context.Context) (*Session, error) {
	mod, err := r.rt.InstantiateModule(ctx, r.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, fmt.Errorf("instantiate text module: %w", err)
	}
	s := &Session{
		mod:      mod,
		fnAlloc:  mod.ExportedFunction("text_alloc"),
		fnFree:   mod.ExportedFunction("text_free"),
		fnSegNew: mod.ExportedFunction("text_segmenter_new"),
		fnSegFre: mod.ExportedFunction("text_segmenter_free"),
		fnSegPsh: mod.ExportedFunction("text_segmenter_push"),
		fnSegFsh: mod.ExportedFunction("text_segmenter_flush"),
		fnStrip:  mod.ExportedFunction("text_strip_markdown"),
		fnExpr:   mod.ExportedFunction("text_parse_expressive"),
	}
	res, err := s.fnSegNew.Call(ctx)
	if err != nil {
		_ = mod.Close(ctx)
		return nil, err
	}
	s.segHandle = res[0]
	return s, nil
}

// Close releases the segmenter handle and closes the WASM module instance.
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.segHandle != 0 {
		_, _ = s.fnSegFre.Call(ctx, s.segHandle)
		s.segHandle = 0
	}
	return s.mod.Close(ctx)
}

func (s *Session) writeString(ctx context.Context, str string) (uint64, error) {
	b := []byte(str)
	res, err := s.fnAlloc.Call(ctx, uint64(len(b)))
	if err != nil {
		return 0, err
	}
	ptr := res[0]
	if len(b) > 0 && !s.mod.Memory().Write(uint32(ptr), b) {
		_, _ = s.fnFree.Call(ctx, ptr, uint64(len(b)))
		return 0, errors.New("wasm memory write failed")
	}
	return ptr, nil
}

func (s *Session) readPacked(ctx context.Context, packed uint64) ([]byte, error) {
	if packed == 0 {
		return nil, errors.New("text wasm call failed")
	}
	ptr := uint32(packed >> 32)
	length := uint32(packed & 0xFFFFFFFF)
	raw, ok := s.mod.Memory().Read(ptr, length)
	if !ok {
		return nil, errors.New("wasm memory read failed")
	}
	out := make([]byte, len(raw))
	copy(out, raw)
	_, _ = s.fnFree.Call(ctx, uint64(ptr), uint64(length))
	return out, nil
}

// PushSentenceChunk feeds a streamed text chunk and returns completed sentences.
func (s *Session) PushSentenceChunk(ctx context.Context, chunk string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ptr, err := s.writeString(ctx, chunk)
	if err != nil {
		return nil, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(chunk))) }()
	res, err := s.fnSegPsh.Call(ctx, s.segHandle, ptr, uint64(len(chunk)))
	if err != nil {
		return nil, err
	}
	raw, err := s.readPacked(ctx, res[0])
	if err != nil {
		return nil, err
	}
	var out []string
	return out, json.Unmarshal(raw, &out)
}

// FlushSentences flushes any remaining buffered text.
func (s *Session) FlushSentences(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.fnSegFsh.Call(ctx, s.segHandle)
	if err != nil {
		return nil, err
	}
	raw, err := s.readPacked(ctx, res[0])
	if err != nil {
		return nil, err
	}
	var out []string
	return out, json.Unmarshal(raw, &out)
}

// StripMarkdown removes common Markdown syntax for TTS playback.
func (s *Session) StripMarkdown(ctx context.Context, input string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ptr, err := s.writeString(ctx, input)
	if err != nil {
		return "", err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(input))) }()
	res, err := s.fnStrip.Call(ctx, ptr, uint64(len(input)))
	if err != nil {
		return "", err
	}
	raw, err := s.readPacked(ctx, res[0])
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// ParseExpressive parses inline expressive tags such as `[laugh]`.
func (s *Session) ParseExpressive(ctx context.Context, input string) ([]ExpressiveSegment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ptr, err := s.writeString(ctx, input)
	if err != nil {
		return nil, err
	}
	defer func() { _, _ = s.fnFree.Call(ctx, ptr, uint64(len(input))) }()
	res, err := s.fnExpr.Call(ctx, ptr, uint64(len(input)))
	if err != nil {
		return nil, err
	}
	raw, err := s.readPacked(ctx, res[0])
	if err != nil {
		return nil, err
	}
	var out []ExpressiveSegment
	return out, json.Unmarshal(raw, &out)
}
