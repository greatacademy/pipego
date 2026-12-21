package llm

import (
	"context"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// UserAggregator collects TranscriptionFrames during a user's turn, appends a
// RoleUser message to Context on UserStoppedSpeakingFrame (or immediately when
// not speaking), and emits a ContextFrame downstream to trigger the LLM.
type UserAggregator struct {
	*pipeline.BaseProcessor

	ctx      *Context
	mu       sync.Mutex
	speaking bool
	buf      strings.Builder
}

// NewUserAggregator creates a UserAggregator bound to llmCtx.
func NewUserAggregator(llmCtx *Context) *UserAggregator {
	ua := &UserAggregator{ctx: llmCtx}
	ua.BaseProcessor = pipeline.NewBaseProcessor("LLMUserAggregator", ua.handleFrame)
	return ua
}

func (ua *UserAggregator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return ua.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		ua.mu.Lock()
		ua.speaking = true
		ua.mu.Unlock()
	case *frames.TranscriptionFrame:
		ua.mu.Lock()
		if ua.buf.Len() > 0 {
			ua.buf.WriteByte(' ')
		}
		ua.buf.WriteString(strings.TrimSpace(f.Text))
		speaking := ua.speaking
		ua.mu.Unlock()
		if !speaking {
			if err := ua.flush(ctx); err != nil {
				return err
			}
		}
	case *frames.UserStoppedSpeakingFrame:
		ua.mu.Lock()
		ua.speaking = false
		ua.mu.Unlock()
		if err := ua.flush(ctx); err != nil {
			return err
		}
	case *frames.LLMRunFrame:
		return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)
	case *frames.FunctionCallResultFrame:
		ua.ctx.AddMessage(Message{
			Role:       RoleTool,
			ToolCallID: f.ToolCallID,
			ToolName:   f.FunctionName,
			Content:    FormatToolResult(f.Result),
		})
		if f.RunLLM {
			return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)
		}
	}

	return ua.PushFrame(ctx, frame, dir)
}

func (ua *UserAggregator) flush(ctx context.Context) error {
	ua.mu.Lock()
	text := strings.TrimSpace(ua.buf.String())
	ua.buf.Reset()
	ua.mu.Unlock()

	if text == "" {
		return nil
	}
	ua.ctx.AddMessage(Message{Role: RoleUser, Content: text})
	return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)
}

// AssistantAggregator records streamed LLMTextFrames into Context as a
// RoleAssistant message when LLMFullResponseEndFrame (or an interruption) arrives.
type AssistantAggregator struct {
	*pipeline.BaseProcessor

	ctx *Context
	mu  sync.Mutex
	buf strings.Builder
}

// NewAssistantAggregator creates an AssistantAggregator bound to llmCtx.
func NewAssistantAggregator(llmCtx *Context) *AssistantAggregator {
	aa := &AssistantAggregator{ctx: llmCtx}
	aa.BaseProcessor = pipeline.NewBaseProcessor("LLMAssistantAggregator", aa.handleFrame)
	return aa
}

func (aa *AssistantAggregator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return aa.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.LLMFullResponseStartFrame:
		aa.mu.Lock()
		aa.buf.Reset()
		aa.mu.Unlock()
	case *frames.LLMTextFrame:
		aa.mu.Lock()
		aa.buf.WriteString(f.Text)
		aa.mu.Unlock()
	case *frames.LLMFullResponseEndFrame, *frames.InterruptionFrame:
		aa.commit()
	}

	return aa.PushFrame(ctx, frame, dir)
}

func (aa *AssistantAggregator) commit() {
	aa.mu.Lock()
	text := strings.TrimSpace(aa.buf.String())
	aa.buf.Reset()
	aa.mu.Unlock()
	if text != "" {
		aa.ctx.AddMessage(Message{Role: RoleAssistant, Content: text})
	}
}

// AggregatorPair bundles matching User and Assistant aggregators for a shared Context.
type AggregatorPair struct {
	User      *UserAggregator
	Assistant *AssistantAggregator
}

// NewAggregatorPair creates a paired UserAggregator and AssistantAggregator for ctx.
func NewAggregatorPair(ctx *Context) AggregatorPair {
	return AggregatorPair{
		User:      NewUserAggregator(ctx),
		Assistant: NewAssistantAggregator(ctx),
	}
}
