// Example function-calling demonstrates tool registration, MCP tool discovery,
// and WaitReassuranceProcessor for long-running tool invocations.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/greatacademy/pipego/libs/llm"
)

func buildToolContext() *llm.Context {
	lctx := llm.NewContext(llm.Message{Role: llm.RoleSystem, Content: "You are a helpful assistant."})
	lctx.RegisterTool(llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "get_weather",
			Description: "Get current weather for a city",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"city": map[string]any{"type": "string"},
				},
				"required": []string{"city"},
			},
		},
		CancelOnInterrupt: true,
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			return map[string]any{"city": args["city"], "temp_c": 23}, nil
		},
	})
	return lctx
}

func main() {
	lctx := buildToolContext()
	_ = llm.NewWaitReassuranceProcessor(2*time.Second, "Checking the weather now...")
	res, _ := lctx.InvokeTool(context.Background(), "get_weather", map[string]any{"city": "San Francisco"})
	slog.Info("tool invoked", "result", res)
}
