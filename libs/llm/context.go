package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// Role identifies the author of a conversation message.
type Role string

const (
	// RoleSystem represents system instructions.
	RoleSystem Role = "system"
	// RoleUser represents a user utterance.
	RoleUser Role = "user"
	// RoleAssistant represents a model response.
	RoleAssistant Role = "assistant"
	// RoleTool represents a tool execution result.
	RoleTool Role = "tool"
)

// ToolCall represents an assistant request to invoke a registered tool.
type ToolCall struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments,omitempty"`
}

// Message is a single turn item stored in Context.
type Message struct {
	Role       Role       `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolName   string     `json:"tool_name,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

// ToolSchema describes a callable tool's name, description, and JSON Schema parameters.
type ToolSchema struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// ToolHandler executes a tool call and returns a JSON-serializable result.
type ToolHandler func(ctx context.Context, args map[string]any) (any, error)

// Tool pairs a ToolSchema with its executable ToolHandler.
type Tool struct {
	Schema            ToolSchema
	Handler           ToolHandler
	CancelOnInterrupt bool
}

// Context holds the thread-safe conversation history and registered tools shared
// between aggregators and an LLM provider.
type Context struct {
	mu       sync.RWMutex
	messages []Message
	tools    map[string]Tool
	toolList []string
}

// NewContext creates a Context initialized with optional starter messages.
func NewContext(messages ...Message) *Context {
	return &Context{
		messages: append([]Message(nil), messages...),
		tools:    make(map[string]Tool),
	}
}

// AddMessage appends a message to the conversation history.
func (c *Context) AddMessage(msg Message) {
	c.mu.Lock()
	c.messages = append(c.messages, msg)
	c.mu.Unlock()
}

// Messages returns a snapshot copy of all messages in order.
func (c *Context) Messages() []Message {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Message, len(c.messages))
	copy(out, c.messages)
	return out
}

// ReplaceMessages atomically replaces the conversation history in Context.
func (c *Context) ReplaceMessages(msgs []Message) {
	c.mu.Lock()
	c.messages = append([]Message(nil), msgs...)
	c.mu.Unlock()
}

// Summarize compresses older messages into a single system summary message when
// message count exceeds maxMessages, preserving any leading system prompt and
// the most recent keepRecent messages.
func (c *Context) Summarize(ctx context.Context, maxMessages, keepRecent int, fn func(context.Context, []Message) (string, error)) (bool, error) {
	c.mu.RLock()
	total := len(c.messages)
	if total <= maxMessages || total <= keepRecent {
		c.mu.RUnlock()
		return false, nil
	}
	snapshot := make([]Message, total)
	copy(snapshot, c.messages)
	c.mu.RUnlock()

	startIdx := 0
	var leading []Message
	if len(snapshot) > 0 && snapshot[0].Role == RoleSystem {
		leading = append(leading, snapshot[0])
		startIdx = 1
	}
	cutIdx := max(startIdx, len(snapshot)-keepRecent)
	toSummarize := snapshot[startIdx:cutIdx]
	if len(toSummarize) == 0 {
		return false, nil
	}
	summary, err := fn(ctx, toSummarize)
	if err != nil {
		return false, err
	}
	next := make([]Message, 0, len(leading)+1+len(snapshot[cutIdx:]))
	next = append(next, leading...)
	next = append(next, Message{Role: RoleSystem, Content: "Summary of earlier conversation: " + summary})
	next = append(next, snapshot[cutIdx:]...)
	c.ReplaceMessages(next)
	return true, nil
}

// RegisterTool registers a callable tool in the context.
func (c *Context) RegisterTool(tool Tool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tools[tool.Schema.Name]; !exists {
		c.toolList = append(c.toolList, tool.Schema.Name)
	}
	c.tools[tool.Schema.Name] = tool
}

// ToolSchemas returns all registered tool schemas in registration order.
func (c *Context) ToolSchemas() []ToolSchema {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ToolSchema, 0, len(c.toolList))
	for _, name := range c.toolList {
		out = append(out, c.tools[name].Schema)
	}
	return out
}

// InvokeTool executes the named tool handler.
func (c *Context) InvokeTool(ctx context.Context, name string, args map[string]any) (any, error) {
	c.mu.RLock()
	tool, ok := c.tools[name]
	c.mu.RUnlock()
	if !ok || tool.Handler == nil {
		return nil, fmt.Errorf("tool %q not registered", name)
	}
	return tool.Handler(ctx, args)
}

// ContextFrame carries a reference to a Context down the pipeline to trigger an LLM turn.
type ContextFrame struct {
	frames.Base
	Context *Context
}

// NewContextFrame creates a ContextFrame wrapping ctx.
func NewContextFrame(ctx *Context) *ContextFrame {
	return &ContextFrame{
		Base:    frames.NewBase("LLMContextFrame", true),
		Context: ctx,
	}
}

// FormatToolResult encodes a tool result into a string for RoleTool messages.
func FormatToolResult(result any) string {
	if s, ok := result.(string); ok {
		return s
	}
	b, err := json.Marshal(result)
	if err != nil {
		return fmt.Sprintf("%v", result)
	}
	return string(b)
}
