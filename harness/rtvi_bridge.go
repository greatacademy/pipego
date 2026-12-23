package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/greatacademy/pipego/rtvi"
)

// Standardized RTVI v1.0 `server-message` / `client-message` subtypes (`t` field)
// for Agent Harness UI synchronization. Official Pipecat web/mobile SDKs handle
// these out of the box via `RTVIEvent.ServerMessage` and `sendClientMessage`.
const (
	// Outgoing server-message subtypes (backend -> client UI).
	MsgAgentRunStart    = "agent.run.start"
	MsgAgentRunSettled  = "agent.run.settled"
	MsgAgentThinking    = "agent.thinking.delta"
	MsgAgentToolStart   = "agent.tool.start"
	MsgAgentToolUpdate  = "agent.tool.update"
	MsgAgentToolEnd     = "agent.tool.end"
	MsgAgentBashUpdate  = "agent.bash.update"
	MsgAgentQueueUpdate = "agent.queue.update"
	MsgAgentCompaction  = "agent.compaction"
	MsgAgentUIRequest   = "agent.ui.request"
	MsgAgentSessionInfo = "agent.session.info"
	MsgAgentTaskStatus  = "agent.task.status"
	MsgAgentError       = "agent.error"

	// Incoming client-message subtypes (client UI -> backend).
	CmdAgentPrompt        = "agent.prompt"
	CmdAgentSteer         = "agent.steer"
	CmdAgentFollowUp      = "agent.follow_up"
	CmdAgentAbort         = "agent.abort"
	CmdAgentUIResponse    = "agent.ui.response"
	CmdAgentState         = "agent.state"
	CmdAgentStats         = "agent.stats"
	CmdAgentCompact       = "agent.compact"
	CmdAgentSetModel      = "agent.model.set"
	CmdAgentSetThinking   = "agent.thinking.set"
	CmdAgentSessionList   = "agent.session.list"
	CmdAgentSessionSwitch = "agent.session.switch"
	CmdAgentSessionFork   = "agent.session.fork"
)

// ServerMessage builds an RTVI v1.0 `server-message` envelope carrying an
// `agent.*` subtype and structured payload.
func ServerMessage(subType string, data any) rtvi.Message {
	return rtvi.NewMessage("server-message", map[string]any{
		"t": subType,
		"d": data,
	})
}

// EventToRTVI maps a normalized harness Event to an RTVI `server-message`
// suitable for rendering rich tool execution cards, thinking panels,
// live terminal output, and interactive approval dialogs on the client.
// Returns (msg, false) for events that are already represented by standard
// RTVI LLM/TTS frames (such as plain text_delta).
func EventToRTVI(ev Event) (rtvi.Message, bool) {
	switch ev.Type {
	case EventAgentStart:
		return ServerMessage(MsgAgentRunStart, map[string]any{"session_id": ev.SessionID}), true
	case EventAgentSettled:
		return ServerMessage(MsgAgentRunSettled, map[string]any{"aborted": ev.Aborted}), true
	case EventThinkingDelta:
		return ServerMessage(MsgAgentThinking, map[string]any{"delta": ev.Thinking}), true
	case EventToolStart:
		return ServerMessage(MsgAgentToolStart, map[string]any{
			"tool_call_id": ev.ToolCallID,
			"tool_name":    ev.ToolName,
			"tool_label":   ev.ToolLabel,
			"args":         ev.ToolArgs,
		}), true
	case EventToolUpdate:
		return ServerMessage(MsgAgentToolUpdate, map[string]any{
			"tool_call_id": ev.ToolCallID,
			"tool_name":    ev.ToolName,
			"output":       ev.ToolResult,
		}), true
	case EventToolEnd:
		payload := map[string]any{
			"tool_call_id": ev.ToolCallID,
			"tool_name":    ev.ToolName,
			"output":       ev.ToolResult,
			"is_error":     ev.ToolIsError,
		}
		if ev.DurationMs != nil {
			payload["duration_ms"] = *ev.DurationMs
		}
		return ServerMessage(MsgAgentToolEnd, payload), true
	case EventBashUpdate:
		return ServerMessage(MsgAgentBashUpdate, map[string]any{
			"id":    ev.BashID,
			"delta": ev.BashDelta,
		}), true
	case EventQueueUpdate:
		return ServerMessage(MsgAgentQueueUpdate, map[string]any{
			"steering":  ev.Steering,
			"follow_up": ev.FollowUp,
		}), true
	case EventCompactionStart:
		return ServerMessage(MsgAgentCompaction, map[string]any{
			"phase":  "start",
			"reason": ev.Reason,
		}), true
	case EventCompactionEnd:
		return ServerMessage(MsgAgentCompaction, map[string]any{
			"phase":   "end",
			"aborted": ev.Aborted,
		}), true
	case EventUIRequest:
		if ev.UIRequest == nil {
			return rtvi.Message{}, false
		}
		return ServerMessage(MsgAgentUIRequest, ev.UIRequest), true
	case EventSessionInfo:
		return ServerMessage(MsgAgentSessionInfo, map[string]any{"session_name": ev.SessionName}), true
	case EventError:
		return ServerMessage(MsgAgentError, map[string]any{"error": ev.Error}), true
	case EventAgentEnd, EventTurnStart, EventTurnEnd, EventTextStart, EventTextDelta, EventTextEnd, EventThinkingStart, EventThinkingEnd:
		return rtvi.Message{}, false
	default:
		return rtvi.Message{}, false
	}
}

// SessionLister returns persisted session summaries for `agent.session.list`
// (for example, `embedSess.ListSessions` in harness/pi/embed or `backend.ListConversations` in harness/pi/durable).
type SessionLister func(ctx context.Context) ([]SessionSummary, error)

// RTVIBridgeOption configures an RTVIBridge.
type RTVIBridgeOption func(*RTVIBridge)

// WithSessionLister configures how `agent.session.list` discovers persisted
// sessions (typically supplied by an embedded harness with an AppHome).
func WithSessionLister(fn SessionLister) RTVIBridgeOption {
	return func(b *RTVIBridge) {
		b.listSessions = fn
	}
}

// RTVIBridge wires incoming RTVI `client-message` commands (`agent.*`) to a
// live harness Session and optional SessionLister.
type RTVIBridge struct {
	session      Session
	listSessions SessionLister
}

// NewRTVIBridge creates an RTVI command bridge for session.
func NewRTVIBridge(session Session, opts ...RTVIBridgeOption) *RTVIBridge {
	b := &RTVIBridge{session: session}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b
}

// Attach installs the bridge on rp.SetClientMessageHandler, chaining fallback
// for non-`agent.*` client messages when fallback is non-nil.
func (b *RTVIBridge) Attach(rp *rtvi.Processor, fallback rtvi.ClientMessageHandler) {
	if rp == nil {
		return
	}
	rp.SetClientMessageHandler(b.Chain(fallback))
}

// Chain returns an rtvi.ClientMessageHandler that serves `agent.*` commands and
// delegates all other message types to fallback.
func (b *RTVIBridge) Chain(fallback rtvi.ClientMessageHandler) rtvi.ClientMessageHandler {
	return func(ctx context.Context, msgType string, data any) (any, error) {
		if !strings.HasPrefix(msgType, "agent.") {
			if fallback != nil {
				return fallback(ctx, msgType, data)
			}
			return nil, nil
		}
		return b.HandleClientMessage(ctx, msgType, data)
	}
}

// HandleClientMessage dispatches one `agent.*` RTVI client-message command.
func (b *RTVIBridge) HandleClientMessage(ctx context.Context, msgType string, data any) (any, error) {
	if b.session == nil && msgType != CmdAgentSessionList {
		return nil, fmt.Errorf("harness session is nil")
	}

	switch msgType {
	case CmdAgentPrompt:
		var req struct {
			Message           string            `json:"message"`
			StreamingBehavior StreamingBehavior `json:"streaming_behavior"`
			Metadata          map[string]any    `json:"metadata"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.Prompt(ctx, req.Message, &PromptOptions{
			StreamingBehavior: req.StreamingBehavior,
			Metadata:          req.Metadata,
		})
		return map[string]any{"accepted": err == nil}, err

	case CmdAgentSteer:
		var req struct {
			Message string `json:"message"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.Steer(ctx, req.Message, nil)
		return map[string]any{"queued": err == nil}, err

	case CmdAgentFollowUp:
		var req struct {
			Message string `json:"message"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.FollowUp(ctx, req.Message, nil)
		return map[string]any{"queued": err == nil}, err

	case CmdAgentAbort:
		err := b.session.Abort(ctx)
		return map[string]any{"aborted": err == nil}, err

	case CmdAgentUIResponse:
		var resp UIResponse
		if err := decodeMap(data, &resp); err != nil {
			return nil, err
		}
		err := b.session.RespondUI(ctx, resp)
		return map[string]any{"delivered": err == nil}, err

	case CmdAgentState:
		return b.session.State(ctx)

	case CmdAgentStats:
		return b.session.Stats(ctx)

	case CmdAgentCompact:
		var req struct {
			Instructions string `json:"instructions"`
		}
		_ = decodeMap(data, &req)
		summary, err := b.session.Compact(ctx, req.Instructions)
		return map[string]any{"summary": summary}, err

	case CmdAgentSetModel:
		var req struct {
			Provider string `json:"provider"`
			ModelID  string `json:"model_id"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.SetModel(ctx, req.Provider, req.ModelID)
		return map[string]any{"ok": err == nil}, err

	case CmdAgentSetThinking:
		var req struct {
			Level string `json:"level"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.SetThinkingLevel(ctx, req.Level)
		return map[string]any{"ok": err == nil}, err

	case CmdAgentSessionList:
		if b.listSessions == nil {
			return map[string]any{"sessions": []SessionSummary{}}, nil
		}
		sessions, err := b.listSessions(ctx)
		return map[string]any{"sessions": sessions}, err

	case CmdAgentSessionSwitch:
		var req struct {
			SessionPath string `json:"session_path"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		err := b.session.SwitchSession(ctx, req.SessionPath)
		return map[string]any{"ok": err == nil}, err

	case CmdAgentSessionFork:
		var req struct {
			EntryID string `json:"entry_id"`
		}
		if err := decodeMap(data, &req); err != nil {
			return nil, err
		}
		text, err := b.session.Fork(ctx, req.EntryID)
		return map[string]any{"text": text}, err

	default:
		return nil, fmt.Errorf("unknown agent client-message %q", msgType)
	}
}

func decodeMap(src any, dst any) error {
	if src == nil {
		return nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}
