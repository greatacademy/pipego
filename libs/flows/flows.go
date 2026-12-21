package flows

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// ContextStrategy controls how the LLM Context is updated when transitioning to a new node.
type ContextStrategy string

const (
	// ContextAppend keeps existing conversation history and appends the new node's messages.
	ContextAppend ContextStrategy = "append"
	// ContextReset clears prior messages and initializes with the new node's role and task messages.
	ContextReset ContextStrategy = "reset"
	// ContextResetWithSummary replaces prior history with a summary message plus the new node's messages.
	ContextResetWithSummary ContextStrategy = "reset_with_summary"
)

// ActionType identifies built-in or custom node actions.
type ActionType string

const (
	// ActionTTSSay speaks Text via a TTSSpeakFrame.
	ActionTTSSay ActionType = "tts_say"
	// ActionEndConversation queues an EndFrame to terminate the session gracefully.
	ActionEndConversation ActionType = "end_conversation"
)

// Action is executed before (PreActions) or after (PostActions) a node becomes active.
type Action struct {
	Type    ActionType
	Text    string
	Data    map[string]any
	Handler func(ctx context.Context, fm *FlowManager) error
}

// FunctionResult is returned by a NodeFunction handler, optionally specifying the next node.
type FunctionResult struct {
	Result   any
	NextNode string
}

// NodeFunction pairs an LLM tool schema with a flow-aware handler.
type NodeFunction struct {
	Schema  llm.ToolSchema
	Handler func(ctx context.Context, args map[string]any, fm *FlowManager) (FunctionResult, error)
}

// NodeConfig declaratively defines one state in a conversational flow.
type NodeConfig struct {
	Name               string
	RoleMessages       []llm.Message
	TaskMessages       []llm.Message
	Functions          []NodeFunction
	PreActions         []Action
	PostActions        []Action
	ContextStrategy    ContextStrategy
	RespondImmediately bool
}

// Summarizer produces a concise summary of prior messages for ContextResetWithSummary.
type Summarizer func(ctx context.Context, history []llm.Message) (string, error)

// FramePusher injects frames into the active pipeline.
type FramePusher interface {
	QueueFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error
}

// FlowManager orchestrates multi-stage conversational flows over a shared llm.Context
// and pipeline FramePusher.
type FlowManager struct {
	lctx       *llm.Context
	pusher     FramePusher
	summarizer Summarizer

	mu          sync.Mutex
	nodes       map[string]NodeConfig
	currentNode string
	state       map[string]any
	actions     map[ActionType]func(ctx context.Context, action Action, fm *FlowManager) error
}

// NewManager creates a FlowManager bound to lctx and pusher.
func NewManager(lctx *llm.Context, pusher FramePusher, summarizer Summarizer) *FlowManager {
	return &FlowManager{
		lctx:       lctx,
		pusher:     pusher,
		summarizer: summarizer,
		nodes:      make(map[string]NodeConfig),
		state:      make(map[string]any),
		actions:    make(map[ActionType]func(ctx context.Context, action Action, fm *FlowManager) error),
	}
}

// RegisterNode adds a declarative NodeConfig to the flow graph.
func (fm *FlowManager) RegisterNode(node NodeConfig) {
	fm.mu.Lock()
	fm.nodes[node.Name] = node
	fm.mu.Unlock()
}

// RegisterAction registers a custom ActionType handler.
func (fm *FlowManager) RegisterAction(typ ActionType, fn func(ctx context.Context, action Action, fm *FlowManager) error) {
	fm.mu.Lock()
	fm.actions[typ] = fn
	fm.mu.Unlock()
}

// SetState stores a key-value pair in the flow's shared session state.
func (fm *FlowManager) SetState(key string, val any) {
	fm.mu.Lock()
	fm.state[key] = val
	fm.mu.Unlock()
}

// State retrieves a value from the flow's shared session state.
func (fm *FlowManager) State(key string) (any, bool) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	v, ok := fm.state[key]
	return v, ok
}

// CurrentNode returns the name of the currently active node.
func (fm *FlowManager) CurrentNode() string {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	return fm.currentNode
}

// Initialize activates the initial node in the flow.
func (fm *FlowManager) Initialize(ctx context.Context, initialNode string) error {
	return fm.TransitionTo(ctx, initialNode)
}

// TransitionTo transitions from the current node (running its PostActions) to
// targetNode (applying its ContextStrategy, registering its Functions, running
// PreActions, and optionally triggering an immediate LLM response).
func (fm *FlowManager) TransitionTo(ctx context.Context, targetNode string) error {
	fm.mu.Lock()
	next, ok := fm.nodes[targetNode]
	if !ok {
		fm.mu.Unlock()
		return fmt.Errorf("flow node %q not registered", targetNode)
	}
	prevName := fm.currentNode
	prev, hasPrev := fm.nodes[prevName]
	fm.mu.Unlock()

	if hasPrev {
		if err := fm.runActions(ctx, prev.PostActions); err != nil {
			return fmt.Errorf("post-actions for %q: %w", prevName, err)
		}
	}

	if err := fm.applyContextStrategy(ctx, next); err != nil {
		return err
	}

	// Register the new node's functions on the shared llm.Context.
	for _, fn := range next.Functions {
		nf := fn
		fm.lctx.RegisterTool(llm.Tool{
			Schema: nf.Schema,
			Handler: func(tctx context.Context, args map[string]any) (any, error) {
				if nf.Handler == nil {
					return nil, errors.New("node function has nil handler")
				}
				fres, err := nf.Handler(tctx, args, fm)
				if err != nil {
					return nil, err
				}
				if fres.NextNode != "" {
					if terr := fm.TransitionTo(tctx, fres.NextNode); terr != nil {
						return fres.Result, terr
					}
				}
				return fres.Result, nil
			},
		})
	}

	fm.mu.Lock()
	fm.currentNode = next.Name
	fm.mu.Unlock()

	if err := fm.runActions(ctx, next.PreActions); err != nil {
		return fmt.Errorf("pre-actions for %q: %w", next.Name, err)
	}

	if next.RespondImmediately && fm.pusher != nil {
		if err := fm.pusher.QueueFrame(ctx, frames.NewLLMRunFrame(), pipeline.Downstream); err != nil {
			return err
		}
	}
	return nil
}

func (fm *FlowManager) applyContextStrategy(ctx context.Context, node NodeConfig) error {
	strategy := node.ContextStrategy
	if strategy == "" {
		strategy = ContextAppend
	}

	switch strategy {
	case ContextAppend:
		for _, m := range node.RoleMessages {
			fm.lctx.AddMessage(m)
		}
		for _, m := range node.TaskMessages {
			fm.lctx.AddMessage(m)
		}
	case ContextReset:
		fm.lctx.ReplaceMessages(append(append([]llm.Message(nil), node.RoleMessages...), node.TaskMessages...))
	case ContextResetWithSummary:
		history := fm.lctx.Messages()
		var summary string
		if fm.summarizer != nil && len(history) > 0 {
			s, err := fm.summarizer(ctx, history)
			if err != nil {
				return fmt.Errorf("summarize context: %w", err)
			}
			summary = s
		}
		fresh := append([]llm.Message(nil), node.RoleMessages...)
		if summary != "" {
			fresh = append(fresh, llm.Message{Role: llm.RoleSystem, Content: "Conversation summary: " + summary})
		}
		fresh = append(fresh, node.TaskMessages...)
		fm.lctx.ReplaceMessages(fresh)
	default:
		return fmt.Errorf("unsupported context strategy %q", strategy)
	}
	return nil
}

func (fm *FlowManager) runActions(ctx context.Context, actions []Action) error {
	for _, a := range actions {
		if a.Handler != nil {
			if err := a.Handler(ctx, fm); err != nil {
				return err
			}
			continue
		}
		switch a.Type {
		case ActionTTSSay:
			if fm.pusher != nil {
				if err := fm.pusher.QueueFrame(ctx, frames.NewTTSSpeakFrame(a.Text), pipeline.Downstream); err != nil {
					return err
				}
			}
		case ActionEndConversation:
			if fm.pusher != nil {
				if err := fm.pusher.QueueFrame(ctx, frames.NewEndFrame(), pipeline.Downstream); err != nil {
					return err
				}
			}
		default:
			fm.mu.Lock()
			custom := fm.actions[a.Type]
			fm.mu.Unlock()
			if custom != nil {
				if err := custom(ctx, a, fm); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
