package main

import (
	"testing"

	"github.com/greatacademy/pipego/libs/llm"
)

func TestOnboardingFlowExample(t *testing.T) {
	lctx := llm.NewContext()
	fm := buildOnboardingFlow(lctx)
	if err := fm.Initialize(t.Context(), "greeting"); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := lctx.InvokeTool(t.Context(), "save_name", map[string]any{"name": "Ada"}); err != nil {
		t.Fatalf("InvokeTool: %v", err)
	}
	if fm.CurrentNode() != "confirm" {
		t.Fatalf("current node = %q, want confirm", fm.CurrentNode())
	}
	if got, ok := fm.State("name"); !ok || got != "Ada" {
		t.Fatalf("state[name] = %v (%v), want Ada", got, ok)
	}
}
