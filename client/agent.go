package client

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/greatacademy/pipego/harness"
	"github.com/greatacademy/pipego/rtvi"
)

// AgentEvent represents a typed `agent.*` RTVI `server-message` emitted by a
// PipeGo server connected to an Agent Harness (such as PiG / Pi).
type AgentEvent struct {
	Type string          `json:"t"`
	Data json.RawMessage `json:"d,omitempty"`
}

// ParseAgentEvent extracts an AgentEvent from an incoming RTVI `server-message`.
// Returns (ev, false) for non-`agent.*` server messages.
func ParseAgentEvent(msg rtvi.Message) (AgentEvent, bool) {
	if msg.Type != "server-message" || msg.Data == nil {
		return AgentEvent{}, false
	}
	raw, err := json.Marshal(msg.Data)
	if err != nil {
		return AgentEvent{}, false
	}
	var ev AgentEvent
	if json.Unmarshal(raw, &ev) != nil || !strings.HasPrefix(ev.Type, "agent.") {
		return AgentEvent{}, false
	}
	return ev, true
}

// DecodeUIRequest decodes an `agent.ui.request` AgentEvent payload into a typed
// harness.UIRequest for rendering interactive approval/select/input dialogs.
func (e AgentEvent) DecodeUIRequest() (harness.UIRequest, error) {
	var req harness.UIRequest
	if err := json.Unmarshal(e.Data, &req); err != nil {
		return harness.UIRequest{}, fmt.Errorf("decode ui request: %w", err)
	}
	return req, nil
}

// SendAgentPrompt sends an `agent.prompt` command over RTVI `client-message`.
func (c *RTVIClient) SendAgentPrompt(ctx context.Context, message string, behavior harness.StreamingBehavior) (rtvi.Message, error) {
	payload := map[string]any{"message": message}
	if behavior != "" {
		payload["streaming_behavior"] = string(behavior)
	}
	return c.SendClientMessage(ctx, harness.CmdAgentPrompt, payload)
}

// SteerAgent injects a mid-flight course correction into the running harness.
func (c *RTVIClient) SteerAgent(ctx context.Context, message string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentSteer, map[string]any{"message": message})
}

// FollowUpAgent queues a follow-up prompt after the active harness turn settles.
func (c *RTVIClient) FollowUpAgent(ctx context.Context, message string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentFollowUp, map[string]any{"message": message})
}

// AbortAgent cancels the active harness turn immediately.
func (c *RTVIClient) AbortAgent(ctx context.Context) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentAbort, nil)
}

// RespondAgentUI answers a pending interactive `agent.ui.request` dialog.
func (c *RTVIClient) RespondAgentUI(ctx context.Context, resp harness.UIResponse) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentUIResponse, resp)
}

// ApproveAgentUI sends a boolean confirmation reply for a pending confirm dialog.
func (c *RTVIClient) ApproveAgentUI(ctx context.Context, requestID string, approved bool) (rtvi.Message, error) {
	return c.RespondAgentUI(ctx, harness.UIResponse{ID: requestID, Confirmed: &approved})
}

// AgentState queries the live harness SessionState via `agent.state`.
func (c *RTVIClient) AgentState(ctx context.Context) (harness.SessionState, error) {
	resp, err := c.SendClientMessage(ctx, harness.CmdAgentState, nil)
	if err != nil {
		return harness.SessionState{}, err
	}
	var st harness.SessionState
	if err := decodeServerResponseData(resp, &st); err != nil {
		return harness.SessionState{}, err
	}
	return st, nil
}

// ListAgentSessions queries persisted JSONL sessions from the server's AppHome
// via `agent.session.list` for rendering Desktop/Web session sidebars.
func (c *RTVIClient) ListAgentSessions(ctx context.Context) ([]harness.SessionSummary, error) {
	resp, err := c.SendClientMessage(ctx, harness.CmdAgentSessionList, nil)
	if err != nil {
		return nil, err
	}
	var out struct {
		Sessions []harness.SessionSummary `json:"sessions"`
	}
	if err := decodeServerResponseData(resp, &out); err != nil {
		return nil, err
	}
	return out.Sessions, nil
}

// SwitchAgentSession switches the server's active harness session to sessionPath.
func (c *RTVIClient) SwitchAgentSession(ctx context.Context, sessionPath string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentSessionSwitch, map[string]any{"session_path": sessionPath})
}

// ForkAgentSession forks the active harness session at entryID.
func (c *RTVIClient) ForkAgentSession(ctx context.Context, entryID string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentSessionFork, map[string]any{"entry_id": entryID})
}

// SetAgentModel switches the harness LLM provider and model ID.
func (c *RTVIClient) SetAgentModel(ctx context.Context, provider, modelID string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentSetModel, map[string]any{
		"provider": provider,
		"model_id": modelID,
	})
}

// SetAgentThinkingLevel updates the harness reasoning effort level.
func (c *RTVIClient) SetAgentThinkingLevel(ctx context.Context, level string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentSetThinking, map[string]any{"level": level})
}

// CompactAgent triggers manual context compaction on the harness.
func (c *RTVIClient) CompactAgent(ctx context.Context, instructions string) (rtvi.Message, error) {
	return c.SendClientMessage(ctx, harness.CmdAgentCompact, map[string]any{"instructions": instructions})
}

func decodeServerResponseData(msg rtvi.Message, dst any) error {
	raw, err := json.Marshal(msg.Data)
	if err != nil {
		return err
	}
	var wrapper struct {
		D json.RawMessage `json:"d"`
	}
	if json.Unmarshal(raw, &wrapper) == nil && len(wrapper.D) > 0 {
		return json.Unmarshal(wrapper.D, dst)
	}
	return json.Unmarshal(raw, dst)
}
