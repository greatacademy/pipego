package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	pigdurable "github.com/Pi-in-Go/PiG/durable"
	durableharness "github.com/Pi-in-Go/PiG/durable/harness"
	"github.com/Pi-in-Go/PiG/schema"
)

// ApprovalPolicy controls which tool calls park on a crash-recoverable
// durable approval gate before execution.
type ApprovalPolicy string

const (
	// ApprovalNone disables approval gating (all tools execute immediately).
	ApprovalNone ApprovalPolicy = "none"
	// ApprovalRisky gates shell execution tools (`bash`, `powershell`) by default.
	ApprovalRisky ApprovalPolicy = "risky"
	// ApprovalAll gates every tool call before execution.
	ApprovalAll ApprovalPolicy = "all"

	approvalMemoKey   = "pipego.approval.pending"
	approvalUntilPref = "pipego.approval.until."
	defaultApprovalTT = 24 * time.Hour
)

// PendingApproval describes a tool call currently parked on a durable
// approval gate, reconstructible directly from storage after a process restart.
type PendingApproval struct {
	ID             string         `json:"id"`
	TaskID         int64          `json:"task_id"`
	ConversationID int64          `json:"conversation_id"`
	ToolName       string         `json:"tool_name"`
	CallID         string         `json:"call_id,omitempty"`
	Arguments      map[string]any `json:"arguments,omitempty"`
	Title          string         `json:"title"`
	Message        string         `json:"message"`
	ExpiresAt      *time.Time     `json:"expires_at,omitempty"`
}

type approvalDecision struct {
	Allow bool `json:"allow"`
}

var approvalSignal = pigdurable.DefineSignal(pigdurable.SignalDefinition[approvalDecision]{
	Name:    "pipego.approvals.decision",
	Version: 1,
	Schema:  schema.Obj(schema.Properties{schema.Prop("allow", schema.Bool())}),
})

func normalizeApprovalPolicy(p ApprovalPolicy) (ApprovalPolicy, error) {
	switch ApprovalPolicy(strings.ToLower(strings.TrimSpace(string(p)))) {
	case "", ApprovalNone:
		return ApprovalNone, nil
	case ApprovalRisky:
		return ApprovalRisky, nil
	case ApprovalAll:
		return ApprovalAll, nil
	default:
		return "", fmt.Errorf("harness/pig/durable: unsupported approval policy %q (choose none, risky, or all)", p)
	}
}

func defaultRiskyToolPredicate(toolName string, _ map[string]any) bool {
	switch strings.ToLower(strings.TrimSpace(toolName)) {
	case "bash", "powershell", "shell":
		return true
	default:
		return false
	}
}

func computeApprovalKey(taskID pigdurable.TaskId, toolName string, args map[string]any) string {
	raw, _ := json.Marshal(args)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d:%s:%s", taskID, toolName, raw))
	return fmt.Sprintf("appr-%d-%s", taskID, hex.EncodeToString(sum[:6]))
}

func formatApprovalPrompt(toolName string, args map[string]any) (title, message string) {
	title = fmt.Sprintf("Approve tool %q", toolName)
	if cmd, ok := args["command"].(string); ok && strings.TrimSpace(cmd) != "" {
		return title, fmt.Sprintf("Allow running command: %s", cmd)
	}
	if len(args) == 0 {
		return title, fmt.Sprintf("Allow executing %s?", toolName)
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return title, fmt.Sprintf("Allow executing %s?", toolName)
	}
	return title, fmt.Sprintf("Allow %s with arguments: %s", toolName, string(raw))
}

func newApprovalExtension(
	policy ApprovalPolicy,
	predicate func(toolName string, args map[string]any) bool,
	timeout time.Duration,
	onPending func(PendingApproval),
) *pigdurable.Extension {
	if timeout <= 0 {
		timeout = defaultApprovalTT
	}
	shouldGate := func(toolName string, args map[string]any) bool {
		if predicate != nil {
			return predicate(toolName, args)
		}
		switch policy {
		case ApprovalAll:
			return true
		case ApprovalRisky:
			return defaultRiskyToolPredicate(toolName, args)
		case ApprovalNone:
			return false
		default:
			return false
		}
	}

	return &pigdurable.Extension{
		Name: "pipego.approvals",
		Hooks: []pigdurable.HookRegistration{
			durableharness.Hook(durableharness.ToolTask, &durableharness.ToolHooks{
				BeforeTool: func(ctx context.Context, call durableharness.ToolHookCall, api durableharness.HookApi) (*durableharness.BeforeToolResult, error) {
					if !shouldGate(call.Name, call.Arguments) {
						return nil, nil
					}
					key := computeApprovalKey(api.TaskId(), call.Name, call.Arguments)
					state, err := pigdurable.ReadSignal(ctx, api, approvalSignal, key)
					if err != nil {
						return nil, err
					}
					fixedUntil, err := api.MemoCandidate(ctx, approvalUntilPref+key, api.Now()+float64(timeout.Milliseconds()))
					if err != nil {
						return nil, err
					}
					until, _ := fixedUntil.(float64)
					title, message := formatApprovalPrompt(call.Name, call.Arguments)

					if state == nil {
						meta := map[string]any{
							"id":      key,
							"tool":    call.Name,
							"call_id": call.ID,
							"args":    call.Arguments,
							"title":   title,
							"message": message,
							"until":   until,
						}
						if _, mErr := api.MemoCandidate(ctx, approvalMemoKey, meta); mErr != nil {
							return nil, mErr
						}
						if onPending != nil {
							exp := time.UnixMilli(int64(until)).UTC()
							onPending(PendingApproval{
								ID:             key,
								TaskID:         int64(api.TaskId()),
								ConversationID: int64(api.ConversationId()),
								ToolName:       call.Name,
								CallID:         call.ID,
								Arguments:      call.Arguments,
								Title:          title,
								Message:        message,
								ExpiresAt:      &exp,
							})
						}
						return &durableharness.BeforeToolResult{
							Sleep: &durableharness.GateSleep{
								Signals: []pigdurable.SignalKey{approvalSignal.Key(key)},
								Until:   &until,
							},
						}, nil
					}
					if state.Kind == pigdurable.SignalStateExpired {
						msg := "Approval timed out"
						return &durableharness.BeforeToolResult{Block: &msg}, nil
					}
					if state.Value.Allow {
						return nil, nil
					}
					msg := "Tool execution denied by user"
					return &durableharness.BeforeToolResult{Block: &msg}, nil
				},
			}),
		},
	}
}

func extractPendingApprovals(ins durableharness.HarnessInspection) []PendingApproval {
	var out []PendingApproval
	for _, t := range ins.Tasks {
		switch t.State.Kind {
		case durableharness.TaskInspectionSleeping,
			durableharness.TaskInspectionPending,
			durableharness.TaskInspectionRunning:
		case durableharness.TaskInspectionWaiting,
			durableharness.TaskInspectionCompleting,
			durableharness.TaskInspectionBlocked:
			continue
		default:
			continue
		}
		rawMeta, ok := t.Record.Memos[approvalMemoKey]
		if !ok || rawMeta == nil {
			continue
		}
		encoded, err := json.Marshal(rawMeta)
		if err != nil {
			continue
		}
		var meta struct {
			ID      string         `json:"id"`
			Tool    string         `json:"tool"`
			CallID  string         `json:"call_id"`
			Args    map[string]any `json:"args"`
			Title   string         `json:"title"`
			Message string         `json:"message"`
			Until   float64        `json:"until"`
		}
		if json.Unmarshal(encoded, &meta) != nil || meta.ID == "" {
			continue
		}
		// Skip once an approval decision or expiry signal has already been recorded.
		if sigState, sErr := pigdurable.ReadSignalMemo(t.Record.Memos, approvalSignal, meta.ID); sErr == nil && sigState != nil {
			continue
		}
		var exp *time.Time
		if meta.Until > 0 {
			ts := time.UnixMilli(int64(meta.Until)).UTC()
			exp = &ts
		} else if t.State.Until != nil && *t.State.Until > 0 {
			ts := time.UnixMilli(int64(*t.State.Until)).UTC()
			exp = &ts
		}
		out = append(out, PendingApproval{
			ID:             meta.ID,
			TaskID:         int64(t.Record.Id),
			ConversationID: int64(t.Record.ConversationId),
			ToolName:       meta.Tool,
			CallID:         meta.CallID,
			Arguments:      meta.Args,
			Title:          meta.Title,
			Message:        meta.Message,
			ExpiresAt:      exp,
		})
	}
	slices.SortFunc(out, func(a, b PendingApproval) int {
		if a.TaskID != b.TaskID {
			if a.TaskID < b.TaskID {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}
