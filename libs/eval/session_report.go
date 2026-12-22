package eval

import (
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// RecordingOptions provides granular per-session control over audio, trace,
// log capture, and PII redaction (inspired by LiveKit Agents' RecordingOptions).
type RecordingOptions struct {
	Audio     bool `json:"audio"`
	Traces    bool `json:"traces"`
	Logs      bool `json:"logs"`
	Redaction bool `json:"redaction"`
}

// DefaultRecordingOptions enables full capture with redaction disabled by default.
func DefaultRecordingOptions() RecordingOptions {
	return RecordingOptions{
		Audio:  true,
		Traces: true,
		Logs:   true,
	}
}

var (
	reEmail = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	reSSN   = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	rePhone = regexp.MustCompile(`\b(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}\b`)
	reCard  = regexp.MustCompile(`\b(?:\d[ -]*?){13,16}\b`)
)

// RedactPII scrubs emails, SSNs, phone numbers, and credit-card-like digit runs from text.
func RedactPII(text string) string {
	s := reEmail.ReplaceAllString(text, "[REDACTED_EMAIL]")
	s = reSSN.ReplaceAllString(s, "[REDACTED_SSN]")
	s = rePhone.ReplaceAllString(s, "[REDACTED_PHONE]")
	s = reCard.ReplaceAllString(s, "[REDACTED_CARD]")
	return s
}

// SessionEvent records a typed timeline entry inside a SessionReport.
type SessionEvent struct {
	Type       string         `json:"type"` // "message", "tool_call", "tool_result", "error"
	Role       string         `json:"role,omitempty"`
	Text       string         `json:"text,omitempty"`
	ToolName   string         `json:"tool_name,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	Args       map[string]any `json:"args,omitempty"`
	Timestamp  time.Time      `json:"timestamp"`
}

// SessionReport bundles timeline events, conversation history, token accounting,
// and recording flags for a completed voice session (inspired by LiveKit Agents' SessionReport).
type SessionReport struct {
	SessionID        string              `json:"session_id"`
	StartedAt        time.Time           `json:"started_at"`
	EndedAt          time.Time           `json:"ended_at"`
	Recording        RecordingOptions    `json:"recording"`
	Events           []SessionEvent      `json:"events"`
	Conversation     []ConversationEntry `json:"conversation"`
	PromptTokens     int                 `json:"prompt_tokens"`
	CompletionTokens int                 `json:"completion_tokens"`
}

// WriteJSON serializes the SessionReport as indented JSON.
func (r *SessionReport) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// SessionReportBuilder is a pipeline.Observer that builds a unified SessionReport
// with optional PII redaction and bounded frame deduplication.
type SessionReportBuilder struct {
	sessionID string
	opts      RecordingOptions
	startedAt time.Time
	seen      *pipeline.BoundedSet[uint64]

	mu               sync.Mutex
	botBuf           strings.Builder
	events           []SessionEvent
	conversation     []ConversationEntry
	promptTokens     int
	completionTokens int
}

// NewSessionReportBuilder creates a SessionReportBuilder observer.
func NewSessionReportBuilder(sessionID string, opts RecordingOptions) *SessionReportBuilder {
	return &SessionReportBuilder{
		sessionID: sessionID,
		opts:      opts,
		startedAt: time.Now().UTC(),
		seen:      pipeline.NewBoundedSet[uint64](8192),
	}
}

// OnProcessFrame ignores process events (records on push).
func (*SessionReportBuilder) OnProcessFrame(pipeline.FrameEvent) {}

func (b *SessionReportBuilder) clean(s string) string {
	if b.opts.Redaction {
		return RedactPII(s)
	}
	return s
}

func (b *SessionReportBuilder) cleanMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = b.cleanValue(v)
	}
	return out
}

func (b *SessionReportBuilder) cleanValue(v any) any {
	if !b.opts.Redaction {
		return v
	}
	switch x := v.(type) {
	case string:
		return RedactPII(x)
	case map[string]any:
		return b.cleanMap(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = b.cleanValue(elem)
		}
		return out
	default:
		return v
	}
}

// OnPushFrame captures messages, tool calls/results, errors, and token usage metrics.
func (b *SessionReportBuilder) OnPushFrame(ev pipeline.FrameEvent) {
	if ev.Frame == nil || !b.seen.Add(ev.Frame.ID()) {
		return
	}
	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()

	switch f := ev.Frame.(type) {
	case *frames.TranscriptionFrame:
		if txt := strings.TrimSpace(f.Text); txt != "" {
			txt = b.clean(txt)
			b.conversation = append(b.conversation, ConversationEntry{Role: "user", Text: txt, Timestamp: now})
			b.events = append(b.events, SessionEvent{Type: "message", Role: "user", Text: txt, Timestamp: now})
		}
	case *frames.LLMFullResponseStartFrame:
		b.botBuf.Reset()
	case *frames.LLMTextFrame:
		b.botBuf.WriteString(f.Text)
	case *frames.LLMFullResponseEndFrame:
		if txt := strings.TrimSpace(b.botBuf.String()); txt != "" {
			txt = b.clean(txt)
			b.conversation = append(b.conversation, ConversationEntry{Role: "assistant", Text: txt, Timestamp: now})
			b.events = append(b.events, SessionEvent{Type: "message", Role: "assistant", Text: txt, Timestamp: now})
		}
		b.botBuf.Reset()
	case *frames.FunctionCallInProgressFrame:
		b.events = append(b.events, SessionEvent{
			Type:       "tool_call",
			ToolName:   f.FunctionName,
			ToolCallID: f.ToolCallID,
			Args:       b.cleanMap(f.Arguments),
			Timestamp:  now,
		})
	case *frames.FunctionCallResultFrame:
		b.events = append(b.events, SessionEvent{
			Type:       "tool_result",
			ToolName:   f.FunctionName,
			ToolCallID: f.ToolCallID,
			Timestamp:  now,
		})
	case *frames.MetricsFrame:
		for _, m := range f.Data {
			if m.Kind == frames.MetricsKindLLMUsage {
				b.promptTokens += m.PromptTok
				b.completionTokens += m.ComplTok
			}
		}
	case *frames.ErrorFrame:
		b.events = append(b.events, SessionEvent{Type: "error", Text: b.clean(f.Message), Timestamp: now})
	}
}

// Build finalizes and returns a snapshot SessionReport.
func (b *SessionReportBuilder) Build() *SessionReport {
	b.mu.Lock()
	defer b.mu.Unlock()
	return &SessionReport{
		SessionID:        b.sessionID,
		StartedAt:        b.startedAt,
		EndedAt:          time.Now().UTC(),
		Recording:        b.opts,
		Events:           append([]SessionEvent(nil), b.events...),
		Conversation:     append([]ConversationEntry(nil), b.conversation...),
		PromptTokens:     b.promptTokens,
		CompletionTokens: b.completionTokens,
	}
}

// RunAssertion provides LiveKit-Agents-inspired fluent sequential event assertions
// over a SessionReport's timeline.
type RunAssertion struct {
	events []SessionEvent
	cursor int
	err    error
}

// ExpectEvents starts a fluent sequential assertion chain over events.
func ExpectEvents(events []SessionEvent) *RunAssertion {
	return &RunAssertion{events: events}
}

func (a *RunAssertion) next() (SessionEvent, bool) {
	if a.err != nil {
		return SessionEvent{}, false
	}
	if a.cursor >= len(a.events) {
		a.err = fmt.Errorf("expected another event at index %d, but timeline ended", a.cursor)
		return SessionEvent{}, false
	}
	ev := a.events[a.cursor]
	a.cursor++
	return ev, true
}

// NextMessage asserts the next event is a message from role whose text contains substr.
func (a *RunAssertion) NextMessage(role, contains string) *RunAssertion {
	ev, ok := a.next()
	if !ok {
		return a
	}
	if ev.Type != "message" || ev.Role != role {
		a.err = fmt.Errorf("event %d: got (%s/%s), want (message/%s)", a.cursor-1, ev.Type, ev.Role, role)
		return a
	}
	if contains != "" && !strings.Contains(strings.ToLower(ev.Text), strings.ToLower(contains)) {
		a.err = fmt.Errorf("event %d: message %q does not contain %q", a.cursor-1, ev.Text, contains)
	}
	return a
}

// NextToolCall asserts the next event is a tool_call for toolName.
func (a *RunAssertion) NextToolCall(toolName string) *RunAssertion {
	ev, ok := a.next()
	if !ok {
		return a
	}
	if ev.Type != "tool_call" || ev.ToolName != toolName {
		a.err = fmt.Errorf("event %d: got (%s/%s), want (tool_call/%s)", a.cursor-1, ev.Type, ev.ToolName, toolName)
	}
	return a
}

// NextToolResult asserts the next event is a tool_result for toolName.
func (a *RunAssertion) NextToolResult(toolName string) *RunAssertion {
	ev, ok := a.next()
	if !ok {
		return a
	}
	if ev.Type != "tool_result" || ev.ToolName != toolName {
		a.err = fmt.Errorf("event %d: got (%s/%s), want (tool_result/%s)", a.cursor-1, ev.Type, ev.ToolName, toolName)
	}
	return a
}

// NoMoreEvents asserts that all events in the timeline have been consumed.
func (a *RunAssertion) NoMoreEvents() *RunAssertion {
	if a.err == nil && a.cursor < len(a.events) {
		a.err = fmt.Errorf("expected no more events, but %d remaining (next: %+v)", len(a.events)-a.cursor, a.events[a.cursor])
	}
	return a
}

// Err returns the first assertion error encountered in the chain, or nil if all passed.
func (a *RunAssertion) Err() error { return a.err }
