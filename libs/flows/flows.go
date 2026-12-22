package flows

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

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
	// ActionFunction invokes Action.Handler immediately.
	ActionFunction ActionType = "function"
)

// Action is executed before (PreActions) or after (PostActions) a node's turn.
type Action struct {
	Type    ActionType
	Text    string
	Data    map[string]any
	Handler func(ctx context.Context, fm *FlowManager) error
}

// FunctionResult is returned by a NodeFunction handler, specifying either a registered
// static NextNode name or an on-the-fly dynamic NextNodeConfig (Dynamic Flows).
type FunctionResult struct {
	Result         any
	NextNode       string
	NextNodeConfig *NodeConfig
}

// NodeFunction pairs an LLM tool schema with a flow-aware handler.
type NodeFunction struct {
	Schema            llm.ToolSchema
	CancelOnInterrupt bool
	Handler           func(ctx context.Context, args map[string]any, fm *FlowManager) (FunctionResult, error)
}

// NodeConfig declaratively defines one state in a static or dynamic conversational flow.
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

// FlowManager orchestrates static and dynamic multi-stage conversational flows over
// a shared llm.Context and pipeline FramePusher, cleanly scoping node functions vs
// global functions and executing PostActions when a node's response completes.
type FlowManager struct {
	lctx       *llm.Context
	pusher     FramePusher
	summarizer Summarizer

	mu                 sync.Mutex
	nodes              map[string]NodeConfig
	globalTools        map[string]struct{}
	activeNodeTools    []string
	currentNode        string
	postActionsPending bool
	dynSeq             atomic.Uint64
	state              map[string]any
	actions            map[ActionType]func(ctx context.Context, action Action, fm *FlowManager) error
}

// NewManager creates a FlowManager bound to lctx and pusher.
func NewManager(lctx *llm.Context, pusher FramePusher, summarizer Summarizer) *FlowManager {
	return &FlowManager{
		lctx:        lctx,
		pusher:      pusher,
		summarizer:  summarizer,
		nodes:       make(map[string]NodeConfig),
		globalTools: make(map[string]struct{}),
		state:       make(map[string]any),
		actions:     make(map[ActionType]func(ctx context.Context, action Action, fm *FlowManager) error),
	}
}

// RegisterNode adds a static declarative NodeConfig to the flow graph.
func (fm *FlowManager) RegisterNode(node NodeConfig) {
	fm.mu.Lock()
	fm.nodes[node.Name] = node
	fm.mu.Unlock()
}

// RegisterGlobalFunction registers a flow-wide function that persists across all node transitions.
func (fm *FlowManager) RegisterGlobalFunction(nf NodeFunction) {
	fm.mu.Lock()
	fm.globalTools[nf.Schema.Name] = struct{}{}
	fm.mu.Unlock()
	fm.registerNodeFunction(nf)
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

// Initialize activates the initial static node in the flow.
func (fm *FlowManager) Initialize(ctx context.Context, initialNode string) error {
	return fm.TransitionTo(ctx, initialNode)
}

// InitializeDynamic activates a dynamically constructed initial NodeConfig directly.
func (fm *FlowManager) InitializeDynamic(ctx context.Context, node NodeConfig) error {
	return fm.TransitionToNode(ctx, node)
}

// CompleteTurn executes the active node's pending PostActions immediately after its
// LLM/TTS response finishes (invoked automatically when FlowManager.Processor() is in the pipeline).
func (fm *FlowManager) CompleteTurn(ctx context.Context) error {
	fm.mu.Lock()
	if !fm.postActionsPending {
		fm.mu.Unlock()
		return nil
	}
	cur, ok := fm.nodes[fm.currentNode]
	fm.postActionsPending = false
	fm.mu.Unlock()
	if !ok || len(cur.PostActions) == 0 {
		return nil
	}
	return fm.runActions(ctx, cur.PostActions)
}

// Processor returns a pipeline Processor that automatically triggers CompleteTurn
// (running active node PostActions) whenever LLMFullResponseEndFrame passes downstream.
func (fm *FlowManager) Processor() pipeline.Processor {
	return pipeline.FuncProcessor("FlowPostActionTrigger", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if err := bp.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		if dir == pipeline.Downstream {
			if _, ok := f.(*frames.LLMFullResponseEndFrame); ok {
				if err := fm.CompleteTurn(ctx); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// TransitionTo transitions to a registered static targetNode by name.
func (fm *FlowManager) TransitionTo(ctx context.Context, targetNode string) error {
	fm.mu.Lock()
	next, ok := fm.nodes[targetNode]
	fm.mu.Unlock()
	if !ok {
		return fmt.Errorf("flow node %q not registered", targetNode)
	}
	return fm.TransitionToNode(ctx, next)
}

// TransitionToNode transitions to next (supporting both static registered nodes and
// dynamically constructed on-the-fly NodeConfigs), unregistering prior node-scoped tools,
// applying next.ContextStrategy, registering next.Functions, and executing PreActions.
func (fm *FlowManager) TransitionToNode(ctx context.Context, next NodeConfig) error {
	if next.Name == "" {
		next.Name = fmt.Sprintf("dynamic_node_%d", fm.dynSeq.Add(1))
	}

	fm.mu.Lock()
	fm.nodes[next.Name] = next
	prevName := fm.currentNode
	prev, hasPrev := fm.nodes[prevName]
	runRemainingPost := hasPrev && fm.postActionsPending
	fm.postActionsPending = false
	oldNodeTools := append([]string(nil), fm.activeNodeTools...)
	fm.activeNodeTools = fm.activeNodeTools[:0]
	fm.mu.Unlock()

	if runRemainingPost && len(prev.PostActions) > 0 {
		if err := fm.runActions(ctx, prev.PostActions); err != nil {
			return fmt.Errorf("post-actions for %q: %w", prevName, err)
		}
	}

	// Unregister previous node-scoped functions without removing global functions.
	for _, toolName := range oldNodeTools {
		fm.mu.Lock()
		_, isGlobal := fm.globalTools[toolName]
		fm.mu.Unlock()
		if !isGlobal {
			fm.lctx.UnregisterTool(toolName)
		}
	}

	if err := fm.applyContextStrategy(ctx, next); err != nil {
		return err
	}

	// Register the new node's functions on the shared llm.Context.
	newToolNames := make([]string, 0, len(next.Functions))
	for _, fn := range next.Functions {
		newToolNames = append(newToolNames, fn.Schema.Name)
		fm.registerNodeFunction(fn)
	}

	fm.mu.Lock()
	fm.currentNode = next.Name
	fm.activeNodeTools = newToolNames
	fm.postActionsPending = len(next.PostActions) > 0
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

func (fm *FlowManager) registerNodeFunction(nf NodeFunction) {
	fm.lctx.RegisterTool(llm.Tool{
		Schema:            nf.Schema,
		CancelOnInterrupt: nf.CancelOnInterrupt,
		Handler: func(tctx context.Context, args map[string]any) (any, error) {
			if nf.Handler == nil {
				return nil, errors.New("node function has nil handler")
			}
			fres, err := nf.Handler(tctx, args, fm)
			if err != nil {
				return nil, err
			}
			switch {
			case fres.NextNodeConfig != nil:
				if terr := fm.TransitionToNode(tctx, *fres.NextNodeConfig); terr != nil {
					return fres.Result, terr
				}
			case fres.NextNode != "":
				if terr := fm.TransitionTo(tctx, fres.NextNode); terr != nil {
					return fres.Result, terr
				}
			}
			return fres.Result, nil
		},
	})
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
		case ActionFunction:
			// Handled above if Handler != nil; no-op when nil.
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
