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

	fm.RegisterGlobalFunction(flows.NodeFunction{
		Schema: llm.ToolSchema{Name: "escalate_human", Description: "Transfer to agent"},
		Handler: func(_ context.Context, _ map[string]any, _ *flows.FlowManager) (flows.FunctionResult, error) {
			return flows.FunctionResult{Result: "transferred"}, nil
		},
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

	// Verify PostActions execute immediately when the node's LLM response finishes via fm.Processor().
	if _, err := pipeline.RunTest(t.Context(), []pipeline.Processor{fm.Processor()}, frames.NewLLMFullResponseEndFrame()); err != nil {
		t.Fatalf("RunTest FlowProcessor: %v", err)
	}
	if !postRan {
		t.Fatalf("expected greeting PostActions to run upon LLMFullResponseEndFrame")
	}

	// Invoke tool on greeting node -> should transition to closing and unregister confirm_order while preserving escalate_human.
	if _, err := lctx.InvokeTool(t.Context(), "confirm_order", map[string]any{"id": "ORD-9"}); err != nil {
		t.Fatalf("InvokeTool: %v", err)
	}
	if _, err := lctx.InvokeTool(t.Context(), "confirm_order", nil); err == nil {
		t.Fatalf("expected node-scoped confirm_order to be unregistered after leaving greeting")
	}
	if _, err := lctx.InvokeTool(t.Context(), "escalate_human", nil); err != nil {
		t.Fatalf("expected global function escalate_human to remain active: %v", err)
	}

	if fm.CurrentNode() != "closing" {
		t.Fatalf("current node: got = %q, want = closing", fm.CurrentNode())
	}
	if id, _ := fm.State("order_id"); id != "ORD-9" {
		t.Fatalf("expected order_id=ORD-9 in state, got = %v", id)
	}

	msgs := lctx.Messages()
	if len(msgs) != 2 || msgs[0].Content != "Conversation summary: User greeted and confirmed order." {
		t.Fatalf("unexpected summarized context: %+v", msgs)
	}
}

func TestDynamicFlowNodeTransition(t *testing.T) {
	lctx := llm.NewContext()
	fm := flows.NewManager(lctx, nil, nil)

	err := fm.InitializeDynamic(t.Context(), flows.NodeConfig{
		Name:         "dynamic_intake",
		TaskMessages: []llm.Message{{Role: llm.RoleSystem, Content: "Collect city."}},
		Functions: []flows.NodeFunction{{
			Schema: llm.ToolSchema{Name: "select_city"},
			Handler: func(_ context.Context, args map[string]any, _ *flows.FlowManager) (flows.FunctionResult, error) {
				city, _ := args["city"].(string)
				return flows.FunctionResult{
					Result: "selected " + city,
					NextNodeConfig: &flows.NodeConfig{
						Name:            "weather_" + city,
						ContextStrategy: flows.ContextReset,
						TaskMessages:    []llm.Message{{Role: llm.RoleSystem, Content: "Report weather for " + city}},
					},
				}, nil
			},
		}},
	})
	if err != nil {
		t.Fatalf("InitializeDynamic: %v", err)
	}
	if _, err := lctx.InvokeTool(t.Context(), "select_city", map[string]any{"city": "tokyo"}); err != nil {
		t.Fatalf("InvokeTool select_city: %v", err)
	}
	if fm.CurrentNode() != "weather_tokyo" {
		t.Fatalf("expected dynamic node weather_tokyo, got %q", fm.CurrentNode())
	}
}
