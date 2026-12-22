package pipeline

import (
	"context"
	"log/slog"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// LLMLogObserver logs structured LLM response text and tool-call lifecycle events via log/slog.
type LLMLogObserver struct {
	logger *slog.Logger
	mu     sync.Mutex
	seen   map[uint64]struct{}
	buf    strings.Builder
}

// NewLLMLogObserver creates an LLMLogObserver using logger (or slog.Default() if nil).
func NewLLMLogObserver(logger *slog.Logger) *LLMLogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &LLMLogObserver{
		logger: logger,
		seen:   make(map[uint64]struct{}),
	}
}

// OnProcessFrame ignores process events.
func (o *LLMLogObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame logs deduplicated LLM text and function-call events.
func (o *LLMLogObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	switch f := ev.Frame.(type) {
	case *frames.LLMFullResponseStartFrame:
		o.seen[f.ID()] = struct{}{}
		o.buf.Reset()
		o.mu.Unlock()
		o.logger.InfoContext(context.Background(), "llm.response.start", "processor", ev.Processor)
	case *frames.LLMTextFrame:
		o.seen[f.ID()] = struct{}{}
		o.buf.WriteString(f.Text)
		o.mu.Unlock()
	case *frames.LLMFullResponseEndFrame:
		o.seen[f.ID()] = struct{}{}
		text := o.buf.String()
		o.buf.Reset()
		o.mu.Unlock()
		o.logger.InfoContext(context.Background(), "llm.response.end", "processor", ev.Processor, "text", text)
	case *frames.FunctionCallInProgressFrame:
		o.seen[f.ID()] = struct{}{}
		o.mu.Unlock()
		o.logger.InfoContext(context.Background(), "llm.tool.call",
			"processor", ev.Processor,
			"tool_call_id", f.ToolCallID,
			"function", f.FunctionName,
			"args", RedactSensitiveMap(f.Arguments),
		)
	case *frames.FunctionCallResultFrame:
		o.seen[f.ID()] = struct{}{}
		o.mu.Unlock()
		o.logger.InfoContext(context.Background(), "llm.tool.result",
			"processor", ev.Processor,
			"tool_call_id", f.ToolCallID,
			"function", f.FunctionName,
		)
	default:
		o.mu.Unlock()
	}
}

// TranscriptionLogObserver logs interim and final user/bot transcriptions via log/slog.
type TranscriptionLogObserver struct {
	logger     *slog.Logger
	logInterim bool
	mu         sync.Mutex
	seen       map[uint64]struct{}
}

// NewTranscriptionLogObserver creates a TranscriptionLogObserver.
func NewTranscriptionLogObserver(logger *slog.Logger, logInterim bool) *TranscriptionLogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &TranscriptionLogObserver{
		logger:     logger,
		logInterim: logInterim,
		seen:       make(map[uint64]struct{}),
	}
}

// OnProcessFrame ignores process events.
func (o *TranscriptionLogObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame logs deduplicated TranscriptionFrame and InterimTranscriptionFrame events.
func (o *TranscriptionLogObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	switch f := ev.Frame.(type) {
	case *frames.TranscriptionFrame:
		o.seen[f.ID()] = struct{}{}
		o.mu.Unlock()
		o.logger.InfoContext(context.Background(), "stt.transcription",
			"user_id", f.UserID,
			"language", f.Language,
			"text", f.Text,
		)
	case *frames.InterimTranscriptionFrame:
		if !o.logInterim {
			o.mu.Unlock()
			return
		}
		o.seen[f.ID()] = struct{}{}
		o.mu.Unlock()
		o.logger.DebugContext(context.Background(), "stt.interim",
			"user_id", f.UserID,
			"language", f.Language,
			"text", f.Text,
		)
	default:
		o.mu.Unlock()
	}
}

// MetricsLogObserver logs MetricsFrame samples (TTFB, processing duration, token usage) via log/slog.
type MetricsLogObserver struct {
	logger *slog.Logger
	mu     sync.Mutex
	seen   map[uint64]struct{}
}

// NewMetricsLogObserver creates a MetricsLogObserver.
func NewMetricsLogObserver(logger *slog.Logger) *MetricsLogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &MetricsLogObserver{
		logger: logger,
		seen:   make(map[uint64]struct{}),
	}
}

// OnProcessFrame ignores process events.
func (o *MetricsLogObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame logs deduplicated MetricsFrames.
func (o *MetricsLogObserver) OnPushFrame(ev FrameEvent) {
	mf, ok := ev.Frame.(*frames.MetricsFrame)
	if !ok {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[mf.ID()]; dup {
		o.mu.Unlock()
		return
	}
	o.seen[mf.ID()] = struct{}{}
	o.mu.Unlock()

	for _, d := range mf.Data {
		o.logger.InfoContext(context.Background(), "pipeline.metric",
			"processor", d.Processor,
			"model", d.Model,
			"kind", string(d.Kind),
			"value_seconds", d.Value,
			"prompt_tokens", d.PromptTok,
			"completion_tokens", d.ComplTok,
		)
	}
}

// DebugLogObserver logs low-level frame push and process transitions across the pipeline,
// optionally excluding high-frequency raw audio/image frame prefixes.
type DebugLogObserver struct {
	logger          *slog.Logger
	excludePrefixes []string
}

// NewDebugLogObserver creates a DebugLogObserver excluding any frame whose Name()
// begins with one of excludePrefixes (defaults to excluding InputAudioRawFrame and OutputAudioRawFrame if nil).
func NewDebugLogObserver(logger *slog.Logger, excludePrefixes []string) *DebugLogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	if excludePrefixes == nil {
		excludePrefixes = []string{"InputAudioRawFrame", "OutputAudioRawFrame", "TTSAudioRawFrame"}
	}
	return &DebugLogObserver{
		logger:          logger,
		excludePrefixes: excludePrefixes,
	}
}

func (o *DebugLogObserver) excluded(f frames.Frame) bool {
	if f == nil {
		return true
	}
	name := f.Name()
	for _, p := range o.excludePrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// OnProcessFrame logs frame processing entry on a processor.
func (o *DebugLogObserver) OnProcessFrame(ev FrameEvent) {
	if o.excluded(ev.Frame) {
		return
	}
	o.logger.DebugContext(context.Background(), "frame.process",
		"processor", ev.Processor,
		"frame", ev.Frame.Name(),
		"dir", ev.Direction.String(),
	)
}

// OnPushFrame logs frame emission from a processor.
func (o *DebugLogObserver) OnPushFrame(ev FrameEvent) {
	if o.excluded(ev.Frame) {
		return
	}
	o.logger.DebugContext(context.Background(), "frame.push",
		"processor", ev.Processor,
		"frame", ev.Frame.Name(),
		"dir", ev.Direction.String(),
	)
}
