package flows_test

import (
	"context"
	"sync"
	"testing"

	"github.com/greatacademy/pipego/libs/flows"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type capturePusher struct {
	mu     sync.Mutex
	frames []frames.Frame
}

func (c *capturePusher) QueueFrame(_ context.Context, f frames.Frame, _ pipeline.Direction) error {
	c.mu.Lock()
	c.frames = append(c.frames, f)
	c.mu.Unlock()
	return nil
}

// source: tests/test_flows_flow.py, tests/test_flows_manager.py, tests/test_flows_actions.py, tests/test_flows_context_strategies.py
func TestFlowManagerTransitionsActionsAndContextStrategies(t *testing.T) {
	lctx := llm.NewContext()
	pusher := &capturePusher{}

	fm := flows.NewManager(lctx, pusher, func(_ context.Context, history []llm.Message) (string, error) {
		return "User greeted and confirmed order.", nil
	})

	var postRan bool
	fm.RegisterNode(flows.NodeConfig{
		Name:         "greeting",
		RoleMessages: []llm.Message{{Role: llm.RoleSystem, Content: "You are a receptionist."}},
		TaskMessages: []llm.Message{{Role: llm.RoleSystem, Content: "Ask for order ID."}},
		PreActions:   []flows.Action{{Type: flows.ActionTTSSay, Text: "Welcome!"}},
		PostActions: []flows.Action{{Handler: func(_ context.Context, m *flows.FlowManager) error {
			postRan = true
			m.SetState("greeted", true)
			return nil
		}}},
		Functions: []flows.NodeFunction{{
			Schema: llm.ToolSchema{Name: "confirm_order", Description: "Confirm order ID"},
			Handler: func(_ context.Context, args map[string]any, m *flows.FlowManager) (flows.FunctionResult, error) {
				m.SetState("order_id", args["id"])
				return flows.FunctionResult{Result: "ok", NextNode: "closing"}, nil
			},
		}},
		RespondImmediately: true,
	})

	fm.RegisterNode(flows.NodeConfig{
		Name:            "closing",
		ContextStrategy: flows.ContextResetWithSummary,
		TaskMessages:    []llm.Message{{Role: llm.RoleSystem, Content: "Say goodbye."}},
		PreActions:      []flows.Action{{Type: flows.ActionEndConversation}},
	})

	if err := fm.Initialize(t.Context(), "greeting"); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if fm.CurrentNode() != "greeting" {
		t.Fatalf("current node: got = %q, want = greeting", fm.CurrentNode())
	}

	// Invoke tool on greeting node -> should trigger transition to closing.
	if _, err := lctx.InvokeTool(t.Context(), "confirm_order", map[string]any{"id": "ORD-9"}); err != nil {
		t.Fatalf("InvokeTool: %v", err)
	}
	if !postRan {
		t.Fatalf("expected greeting PostActions to run on transition")
	}
	if fm.CurrentNode() != "closing" {
		t.Fatalf("current node: got = %q, want = closing", fm.CurrentNode())
	}
	if id, _ := fm.State("order_id"); id != "ORD-9" {
		t.Fatalf("expected order_id=ORD-9 in state, got = %v", id)
	}

	// ContextResetWithSummary should have replaced history with summary + closing task message.
	msgs := lctx.Messages()
	if len(msgs) != 2 || msgs[0].Content != "Conversation summary: User greeted and confirmed order." {
		t.Fatalf("unexpected summarized context: %+v", msgs)
	}

	// Pusher should have received TTSSpeakFrame, LLMRunFrame, and EndFrame.
	var gotSpeak, gotRun, gotEnd bool
	for _, f := range pusher.frames {
		switch f.(type) {
		case *frames.TTSSpeakFrame:
			gotSpeak = true
		case *frames.LLMRunFrame:
			gotRun = true
		case *frames.EndFrame:
			gotEnd = true
		}
	}
	if !gotSpeak || !gotRun || !gotEnd {
		t.Fatalf("expected speak/run/end frames, got speak=%v run=%v end=%v", gotSpeak, gotRun, gotEnd)
	}
}
