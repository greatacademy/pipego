package bus

import (
	"context"
	"encoding/json"
)

const (
	// KindUIEvent broadcasts an application-level UI event to connected frontend workers.
	KindUIEvent Kind = "ui.event"
	// KindUIStateUpdate synchronizes structured UI component state across workers.
	KindUIStateUpdate Kind = "ui.state"
	// KindUIAction delivers an interactive user UI action from a frontend client to backend workers.
	KindUIAction Kind = "ui.action"
	// KindUIToast triggers an ephemeral toast/banner notification in connected UIs.
	KindUIToast Kind = "ui.toast"
)

// UIPayload represents a structured frontend/worker UI message transmitted across a WorkerBus.
type UIPayload struct {
	UIKind    Kind           `json:"ui_kind"`
	Component string         `json:"component,omitempty"`
	Action    string         `json:"action,omitempty"`
	Text      string         `json:"text,omitempty"`
	Level     string         `json:"level,omitempty"`
	State     map[string]any `json:"state,omitempty"`
}

// ExtractUIPayload converts a decoded Message.Payload into a typed UIPayload if present.
func ExtractUIPayload(msg Message) (UIPayload, bool) {
	switch p := msg.Payload.(type) {
	case UIPayload:
		return p, true
	case *UIPayload:
		if p != nil {
			return *p, true
		}
	case map[string]any:
		raw, err := json.Marshal(p)
		if err != nil {
			return UIPayload{}, false
		}
		var out UIPayload
		if err := json.Unmarshal(raw, &out); err != nil {
			return UIPayload{}, false
		}
		if out.UIKind != "" || isUIKind(msg.Kind) {
			if out.UIKind == "" {
				out.UIKind = msg.Kind
			}
			return out, true
		}
	}
	return UIPayload{}, false
}

func isUIKind(k Kind) bool {
	switch k {
	case KindUIEvent, KindUIStateUpdate, KindUIAction, KindUIToast:
		return true
	case KindFrame, KindWorkerReady, KindWorkerStopped, KindJobRequest, KindJobUpdate, KindJobResult, KindJobCancel:
		return false
	default:
		return false
	}
}

// UIChannel provides ergonomic typed helpers for publishing and subscribing to UI bus messages.
type UIChannel struct {
	bus    WorkerBus
	source string
}

// NewUIChannel wraps bus for publishing/subscribing UI messages on behalf of source.
func NewUIChannel(b WorkerBus, source string) *UIChannel {
	return &UIChannel{bus: b, source: source}
}

// PublishState broadcasts or targets a component state patch over the WorkerBus.
func (c *UIChannel) PublishState(ctx context.Context, target, component string, state map[string]any) error {
	msg := NewMessage(KindUIStateUpdate, c.source, target, UIPayload{
		UIKind:    KindUIStateUpdate,
		Component: component,
		State:     state,
	})
	return c.bus.Publish(ctx, msg)
}

// PublishToast sends a UI toast notification message.
func (c *UIChannel) PublishToast(ctx context.Context, target, level, text string) error {
	msg := NewMessage(KindUIToast, c.source, target, UIPayload{
		UIKind: KindUIToast,
		Level:  level,
		Text:   text,
	})
	return c.bus.Publish(ctx, msg)
}

// PublishAction dispatches a user UI interaction event to target (or broadcast if target is empty).
func (c *UIChannel) PublishAction(ctx context.Context, target, component, action string, params map[string]any) error {
	msg := NewMessage(KindUIAction, c.source, target, UIPayload{
		UIKind:    KindUIAction,
		Component: component,
		Action:    action,
		State:     params,
	})
	return c.bus.Publish(ctx, msg)
}

// SubscribeUI subscribes subscriberName to UI messages on the underlying WorkerBus.
func (c *UIChannel) SubscribeUI(subscriberName string, handler func(ctx context.Context, msg Message, ui UIPayload) error) func() {
	return c.bus.Subscribe(subscriberName, func(ctx context.Context, msg Message) error {
		ui, ok := ExtractUIPayload(msg)
		if !ok {
			return nil
		}
		return handler(ctx, msg, ui)
	})
}
