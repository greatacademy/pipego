package harness

import (
	"context"
	"encoding/json"
	"time"
)

// StreamingBehavior controls how a prompt sent while the harness is already
// streaming should be delivered.
type StreamingBehavior string

const (
	// StreamingSteer injects the message before the next model call in the active run.
	StreamingSteer StreamingBehavior = "steer"
	// StreamingFollowUp queues the message to run after the active turn settles.
	StreamingFollowUp StreamingBehavior = "followUp"
)

// ImageInput carries an inline multimodal image attached to a prompt or steer.
type ImageInput struct {
	Data     []byte `json:"data"`
	MIMEType string `json:"mime_type"`
}

// PromptOptions configures one prompt invocation on a Session.
type PromptOptions struct {
	Images            []ImageInput      `json:"images,omitempty"`
	StreamingBehavior StreamingBehavior `json:"streaming_behavior,omitempty"`
	Metadata          map[string]any    `json:"metadata,omitempty"`
}

// SessionOptions configures opening a new or resumed harness Session.
// Implementation-specific details (such as isolated AppHome directories for
// in-process embedded harnesses or socket paths for RPC daemons) live on the
// respective Backend's Config.
type SessionOptions struct {
	// WorkDir is the project working directory for coding/tool execution.
	WorkDir string

	// Provider and Model optionally select the initial LLM (e.g. "openai", "gpt-5").
	Provider string
	Model    string

	// ThinkingLevel optionally sets the initial reasoning effort
	// ("off", "minimal", "low", "medium", "high", "xhigh", "max").
	ThinkingLevel string

	// SystemPrompt overrides or augments the harness system prompt.
	SystemPrompt string

	// SessionName sets an initial display name for the session.
	SessionName string

	// ResumePath opens an existing persisted session file when non-empty.
	ResumePath string

	// NoSession disables on-disk session persistence (ephemeral in-memory mode).
	NoSession bool
}

// SessionSummary describes a persisted session entry for rendering Desktop/Web
// session history sidebars over RTVI `agent.session.list`.
type SessionSummary struct {
	ID           string    `json:"id"`
	Name         string    `json:"name,omitempty"`
	Path         string    `json:"path"`
	CWD          string    `json:"cwd,omitempty"`
	CreatedAt    time.Time `json:"created_at,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
	MessageCount int       `json:"message_count"`
	SizeBytes    int64     `json:"size_bytes"`
}

// SessionState reports the live runtime state of a harness Session.
type SessionState struct {
	SessionID           string `json:"session_id,omitempty"`
	SessionFile         string `json:"session_file,omitempty"`
	SessionName         string `json:"session_name,omitempty"`
	Provider            string `json:"provider,omitempty"`
	ModelID             string `json:"model_id,omitempty"`
	ThinkingLevel       string `json:"thinking_level,omitempty"`
	IsStreaming         bool   `json:"is_streaming"`
	IsCompacting        bool   `json:"is_compacting"`
	AutoCompaction      bool   `json:"auto_compaction_enabled"`
	SteeringMode        string `json:"steering_mode,omitempty"`
	FollowUpMode        string `json:"follow_up_mode,omitempty"`
	MessageCount        int    `json:"message_count"`
	PendingMessageCount int    `json:"pending_message_count"`
}

// SessionStats reports accumulated token usage, cost, and context saturation.
type SessionStats struct {
	SessionID         string  `json:"session_id,omitempty"`
	UserMessages      int     `json:"user_messages"`
	AssistantMessages int     `json:"assistant_messages"`
	ToolCalls         int     `json:"tool_calls"`
	ToolResults       int     `json:"tool_results"`
	TotalMessages     int     `json:"total_messages"`
	InputTokens       int64   `json:"input_tokens"`
	OutputTokens      int64   `json:"output_tokens"`
	CacheReadTokens   int64   `json:"cache_read_tokens"`
	CacheWriteTokens  int64   `json:"cache_write_tokens"`
	TotalTokens       int64   `json:"total_tokens"`
	Cost              float64 `json:"cost"`
	ContextWindow     int     `json:"context_window,omitempty"`
	ContextPercent    float64 `json:"context_percent,omitempty"`
}

// UIRequest represents an interactive extension/tool UI prompt emitted by the
// harness (e.g. confirm before running a shell command, select an option, or
// show a status/notification toast).
type UIRequest struct {
	ID          string   `json:"id"`
	Method      string   `json:"method"` // confirm, select, input, notify, setStatus, setWidget, setTitle
	Title       string   `json:"title,omitempty"`
	Message     string   `json:"message,omitempty"`
	Placeholder string   `json:"placeholder,omitempty"`
	Options     []string `json:"options,omitempty"`
	Kind        string   `json:"kind,omitempty"`
	Key         string   `json:"key,omitempty"`
	Text        string   `json:"text,omitempty"`
}

// UIResponse answers a blocking UIRequest (confirm, select, input).
type UIResponse struct {
	ID        string `json:"id"`
	Confirmed *bool  `json:"confirmed,omitempty"`
	Value     string `json:"value,omitempty"`
	Cancelled bool   `json:"cancelled,omitempty"`
}

// EventType enumerates normalized streaming events emitted by a harness Session.
type EventType string

const (
	EventAgentStart      EventType = "agent_start"
	EventAgentEnd        EventType = "agent_end"
	EventAgentSettled    EventType = "agent_settled"
	EventTurnStart       EventType = "turn_start"
	EventTurnEnd         EventType = "turn_end"
	EventTextStart       EventType = "text_start"
	EventTextDelta       EventType = "text_delta"
	EventTextEnd         EventType = "text_end"
	EventThinkingStart   EventType = "thinking_start"
	EventThinkingDelta   EventType = "thinking_delta"
	EventThinkingEnd     EventType = "thinking_end"
	EventToolStart       EventType = "tool_start"
	EventToolUpdate      EventType = "tool_update"
	EventToolEnd         EventType = "tool_end"
	EventBashUpdate      EventType = "bash_update"
	EventQueueUpdate     EventType = "queue_update"
	EventCompactionStart EventType = "compaction_start"
	EventCompactionEnd   EventType = "compaction_end"
	EventUIRequest       EventType = "ui_request"
	EventSessionInfo     EventType = "session_info"
	EventError           EventType = "error"
)

// Event is one normalized event produced by an Agent Harness Session.
type Event struct {
	Type        EventType       `json:"type"`
	SessionID   string          `json:"session_id,omitempty"`
	SessionName string          `json:"session_name,omitempty"`
	Text        string          `json:"text,omitempty"`
	Thinking    string          `json:"thinking,omitempty"`
	ToolCallID  string          `json:"tool_call_id,omitempty"`
	ToolName    string          `json:"tool_name,omitempty"`
	ToolLabel   string          `json:"tool_label,omitempty"`
	ToolArgs    json.RawMessage `json:"tool_args,omitempty"`
	ToolResult  string          `json:"tool_result,omitempty"`
	ToolIsError bool            `json:"tool_is_error,omitempty"`
	DurationMs  *int64          `json:"duration_ms,omitempty"`
	BashID      string          `json:"bash_id,omitempty"`
	BashDelta   string          `json:"bash_delta,omitempty"`
	Steering    []string        `json:"steering,omitempty"`
	FollowUp    []string        `json:"follow_up,omitempty"`
	Reason      string          `json:"reason,omitempty"`
	Aborted     bool            `json:"aborted,omitempty"`
	WillRetry   bool            `json:"will_retry,omitempty"`
	UIRequest   *UIRequest      `json:"ui_request,omitempty"`
	Error       string          `json:"error,omitempty"`
	Raw         json.RawMessage `json:"raw,omitempty"`
}

// Session is a live, stateful Agent Harness session supporting streaming events,
// mid-run steering, interactive UI approvals, compaction, and branching.
type Session interface {
	Prompt(ctx context.Context, text string, opts *PromptOptions) error
	Steer(ctx context.Context, text string, images []ImageInput) error
	FollowUp(ctx context.Context, text string, images []ImageInput) error
	Abort(ctx context.Context) error
	RespondUI(ctx context.Context, resp UIResponse) error
	State(ctx context.Context) (SessionState, error)
	Stats(ctx context.Context) (SessionStats, error)
	Compact(ctx context.Context, instructions string) (string, error)
	SetModel(ctx context.Context, provider, modelID string) error
	SetThinkingLevel(ctx context.Context, level string) error
	Fork(ctx context.Context, entryID string) (string, error)
	SwitchSession(ctx context.Context, sessionPath string) error
	Events() <-chan Event
	Close() error
}

// Backend opens harness Sessions (e.g. harness/pi/rpc, harness/pi/embed, or harness/pi/durable).
type Backend interface {
	Open(ctx context.Context, opts SessionOptions) (Session, error)
}
