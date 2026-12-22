// Example context-memory demonstrates automatic rolling conversation
// summarization and JSON disk persistence across sessions (mirroring Pipecat
// examples/context-summarization and examples/persistent-context).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/greatacademy/pipego/libs/llm"
)

func saveContext(path string, lctx *llm.Context) error {
	raw, err := json.MarshalIndent(lctx.Messages(), "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

func loadContext(path string) (*llm.Context, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var msgs []llm.Message
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, err
	}
	return llm.NewContext(msgs...), nil
}

func runContextMemoryWorkflow(ctx context.Context, storePath string) (*llm.Context, bool, error) {
	lctx := llm.NewContext(llm.Message{
		Role:    llm.RoleSystem,
		Content: "You are a personal concierge remembering user preferences.",
	})

	// Simulate an 8-turn conversation that exceeds the rolling window.
	turns := []struct{ user, bot string }{
		{"I prefer window seats.", "Noted: window seats."},
		{"I am vegetarian.", "Noted: vegetarian meals."},
		{"My home airport is SFO.", "Got it, SFO."},
		{"Book me a flight to Seattle.", "Searching SFO to SEA flights."},
	}
	for _, turn := range turns {
		lctx.AddMessage(llm.Message{Role: llm.RoleUser, Content: turn.user})
		lctx.AddMessage(llm.Message{Role: llm.RoleAssistant, Content: turn.bot})
	}

	// Compress older messages once message count exceeds 6, keeping the 2 most recent.
	summarized, err := lctx.Summarize(ctx, 6, 2, func(_ context.Context, older []llm.Message) (string, error) {
		var parts []string
		for _, m := range older {
			if m.Role == llm.RoleUser {
				parts = append(parts, m.Content)
			}
		}
		return fmt.Sprintf("Summary of prior preferences: %s", strings.Join(parts, " ")), nil
	})
	if err != nil {
		return nil, false, err
	}

	// Persist to disk and reload into a fresh session.
	if err := saveContext(storePath, lctx); err != nil {
		return nil, summarized, err
	}
	reloaded, err := loadContext(storePath)
	return reloaded, summarized, err
}

func main() {
	storePath := filepath.Join(os.TempDir(), "pipego-context-memory.json")
	reloaded, summarized, err := runContextMemoryWorkflow(context.Background(), storePath)
	if err != nil {
		slog.Error("context-memory example failed", "error", err)
		os.Exit(1)
	}
	slog.Info("context summarized and persisted",
		"summarized", summarized,
		"reloaded_messages", len(reloaded.Messages()),
		"store_path", storePath,
	)
}
