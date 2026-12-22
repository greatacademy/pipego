package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/llm"
)

func TestContextMemoryExample(t *testing.T) {
	storePath := filepath.Join(t.TempDir(), "session.json")
	reloaded, summarized, err := runContextMemoryWorkflow(t.Context(), storePath)
	if err != nil {
		t.Fatalf("runContextMemoryWorkflow: %v", err)
	}
	if !summarized {
		t.Fatalf("expected conversation to be summarized")
	}
	msgs := reloaded.Messages()
	// System prompt + summary message + 2 most recent messages = 4.
	if len(msgs) != 4 {
		t.Fatalf("expected 4 compacted messages after reload, got %d: %+v", len(msgs), msgs)
	}
	if msgs[0].Role != llm.RoleSystem {
		t.Fatalf("expected system prompt preserved at index 0, got %+v", msgs[0])
	}
	if !strings.Contains(msgs[1].Content, "window seats") || !strings.Contains(msgs[1].Content, "vegetarian") {
		t.Fatalf("expected summarized preferences in index 1, got %q", msgs[1].Content)
	}
}
