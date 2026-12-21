// Example flows-bot demonstrates a multi-stage onboarding conversation using
// PipeGo's libs/flows state machine with tool-driven node transitions.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/greatacademy/pipego/libs/flows"
	"github.com/greatacademy/pipego/libs/llm"
)

func buildOnboardingFlow(lctx *llm.Context) *flows.FlowManager {
	fm := flows.NewManager(lctx, nil, nil)
	fm.RegisterNode(flows.NodeConfig{
		Name:            "greeting",
		RoleMessages:    []llm.Message{{Role: llm.RoleSystem, Content: "Welcome the caller and ask for their name."}},
		ContextStrategy: flows.ContextAppend,
		Functions: []flows.NodeFunction{{
			Schema: llm.ToolSchema{Name: "save_name", Description: "Save caller name"},
			Handler: func(_ context.Context, args map[string]any, m *flows.FlowManager) (flows.FunctionResult, error) {
				m.SetState("name", args["name"])
				return flows.FunctionResult{Result: map[string]any{"saved": true}, NextNode: "confirm"}, nil
			},
		}},
	})
	fm.RegisterNode(flows.NodeConfig{
		Name:            "confirm",
		RoleMessages:    []llm.Message{{Role: llm.RoleSystem, Content: "Confirm the caller's onboarding details and say goodbye."}},
		ContextStrategy: flows.ContextReset,
	})
	return fm
}

func main() {
	lctx := llm.NewContext()
	fm := buildOnboardingFlow(lctx)
	if err := fm.Initialize(context.Background(), "greeting"); err != nil {
		slog.Error("flow set node failed", "error", err)
		os.Exit(1)
	}
	_, _ = lctx.InvokeTool(context.Background(), "save_name", map[string]any{"name": "Ada"})
	name, _ := fm.State("name")
	slog.Info("onboarding flow transitioned", "node", fm.CurrentNode(), "name", name)
}
