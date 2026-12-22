package llm

import (
	"context"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// GuardrailHook identifies the pipeline stage at which a guardrail evaluates text.
type GuardrailHook string

const (
	// HookUserTurn evaluates finalized user TranscriptionFrames before they trigger an LLM turn.
	HookUserTurn GuardrailHook = "user_turn"
	// HookAgentSentence evaluates each completed agent sentence before TTS playback.
	HookAgentSentence GuardrailHook = "agent_sentence"
	// HookAgentTurn evaluates the complete agent response on LLMFullResponseEndFrame.
	HookAgentTurn GuardrailHook = "agent_turn"
)

// GuardrailAction describes what the GuardrailProcessor should do with evaluated content.
type GuardrailAction string

const (
	// GuardrailAllow lets the frame flow downstream unmodified.
	GuardrailAllow GuardrailAction = "allow"
	// GuardrailBlock halts the current turn and optionally speaks GuardrailDecision.Say.
	GuardrailBlock GuardrailAction = "block"
	// GuardrailSteer injects single-turn steering instructions into the LLM Context
	// and optionally runs mandatory pre-reply tools.
	GuardrailSteer GuardrailAction = "steer"
)

// GuardrailOnError determines behavior when a guardrail evaluator returns an error.
type GuardrailOnError string

const (
	// GuardrailOnErrorAllow fails open when an evaluator errors.
	GuardrailOnErrorAllow GuardrailOnError = "allow"
	// GuardrailOnErrorBlock fails closed when an evaluator errors.
	GuardrailOnErrorBlock GuardrailOnError = "block"
)

// GuardrailDecision is returned by a GuardrailFunc evaluator.
type GuardrailDecision struct {
	Action       GuardrailAction
	Reason       string
	Say          string
	Instructions string
	ToolCalls    map[string]map[string]any
}

// CombineGuardrailDecisions merges multiple guardrail decisions using LiveKit
// Agents' precedence rules: the first Block wins immediately; otherwise Steer
// decisions join their non-empty Instructions and merge ToolCalls keeping the
// first conflicting tool arguments.
func CombineGuardrailDecisions(decisions ...GuardrailDecision) GuardrailDecision {
	var (
		hasSteer     bool
		instructions []string
		toolCalls    map[string]map[string]any
	)
	for _, d := range decisions {
		switch d.Action {
		case GuardrailBlock:
			return d
		case GuardrailSteer:
			hasSteer = true
			if s := strings.TrimSpace(d.Instructions); s != "" {
				instructions = append(instructions, s)
			}
			for name, args := range d.ToolCalls {
				if toolCalls == nil {
					toolCalls = make(map[string]map[string]any)
				}
				if _, exists := toolCalls[name]; !exists {
					toolCalls[name] = args
				}
			}
		case GuardrailAllow, "":
		}
	}
	if hasSteer {
		return GuardrailDecision{
			Action:       GuardrailSteer,
			Instructions: strings.Join(instructions, "\n"),
			ToolCalls:    toolCalls,
		}
	}
	return GuardrailDecision{Action: GuardrailAllow}
}

// GuardrailFunc inspects text at hook and returns a GuardrailDecision.
type GuardrailFunc func(ctx context.Context, hook GuardrailHook, text string) (GuardrailDecision, error)

// GuardrailConfig configures a GuardrailProcessor (inspired by LiveKit Agents'
// beta/guardrail.py DecisionGuardrail).
type GuardrailConfig struct {
	Context     *Context
	Evaluator   GuardrailFunc
	Hooks       []GuardrailHook
	OnError     GuardrailOnError
	FallbackSay string
	OnDecision  func(hook GuardrailHook, text string, dec GuardrailDecision)
}

// GuardrailProcessor evaluates user turns, streamed agent sentences, and complete
// agent turns, capable of blocking unsafe content or steering the LLM for a single turn.
type GuardrailProcessor struct {
	*pipeline.BaseProcessor
	cfg   GuardrailConfig
	hooks map[GuardrailHook]bool

	mu           sync.Mutex
	blockedTurn  bool
	sentenceBuf  strings.Builder
	fullReplyBuf strings.Builder
}

// NewGuardrailProcessor creates a GuardrailProcessor.
func NewGuardrailProcessor(cfg GuardrailConfig) *GuardrailProcessor {
	if cfg.OnError == "" {
		cfg.OnError = GuardrailOnErrorAllow
	}
	hookMap := make(map[GuardrailHook]bool)
	if len(cfg.Hooks) == 0 {
		hookMap[HookUserTurn] = true
		hookMap[HookAgentSentence] = true
	} else {
		for _, h := range cfg.Hooks {
			hookMap[h] = true
		}
	}
	gp := &GuardrailProcessor{
		cfg:   cfg,
		hooks: hookMap,
	}
	gp.BaseProcessor = pipeline.NewBaseProcessor("GuardrailProcessor", gp.handleFrame)
	return gp
}

func (gp *GuardrailProcessor) evaluate(ctx context.Context, hook GuardrailHook, text string) GuardrailDecision {
	if gp.cfg.Evaluator == nil || !gp.hooks[hook] || strings.TrimSpace(text) == "" {
		return GuardrailDecision{Action: GuardrailAllow}
	}
	dec, err := gp.cfg.Evaluator(ctx, hook, text)
	if err != nil {
		if gp.cfg.OnError == GuardrailOnErrorBlock {
			dec = GuardrailDecision{
				Action: GuardrailBlock,
				Reason: "guardrail evaluator error: " + err.Error(),
				Say:    gp.cfg.FallbackSay,
			}
		} else {
			dec = GuardrailDecision{Action: GuardrailAllow, Reason: "evaluator error (allowed)"}
		}
	}
	if dec.Action == "" {
		dec.Action = GuardrailAllow
	}
	if gp.cfg.OnDecision != nil {
		gp.cfg.OnDecision(hook, text, dec)
	}
	return dec
}

func (gp *GuardrailProcessor) applySteer(ctx context.Context, dec GuardrailDecision) {
	if gp.cfg.Context == nil {
		return
	}
	for toolName, args := range dec.ToolCalls {
		res, err := gp.cfg.Context.InvokeTool(ctx, toolName, args)
		if err != nil {
			res = map[string]string{"error": err.Error()}
		}
		gp.cfg.Context.AddMessage(Message{
			Role:     RoleTool,
			ToolName: toolName,
			Content:  FormatToolResult(res),
		})
	}
	if strings.TrimSpace(dec.Instructions) != "" {
		gp.cfg.Context.AddMessage(Message{
			Role:    RoleSystem,
			Content: dec.Instructions,
		})
	}
}

func (gp *GuardrailProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return gp.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		gp.mu.Lock()
		gp.blockedTurn = false
		gp.sentenceBuf.Reset()
		gp.fullReplyBuf.Reset()
		gp.mu.Unlock()
		return gp.PushFrame(ctx, frame, dir)

	case *frames.TranscriptionFrame:
		dec := gp.evaluate(ctx, HookUserTurn, f.Text)
		switch dec.Action {
		case GuardrailBlock:
			if dec.Say != "" {
				return gp.PushFrame(ctx, frames.NewTTSSpeakFrame(dec.Say), pipeline.Downstream)
			}
			return nil
		case GuardrailSteer:
			gp.applySteer(ctx, dec)
			return gp.PushFrame(ctx, frame, dir)
		case GuardrailAllow:
			return gp.PushFrame(ctx, frame, dir)
		}

	case *frames.LLMFullResponseStartFrame:
		gp.mu.Lock()
		gp.blockedTurn = false
		gp.sentenceBuf.Reset()
		gp.fullReplyBuf.Reset()
		gp.mu.Unlock()
		return gp.PushFrame(ctx, frame, dir)

	case *frames.LLMTextFrame:
		gp.mu.Lock()
		if gp.blockedTurn {
			gp.mu.Unlock()
			return nil
		}
		gp.fullReplyBuf.WriteString(f.Text)
		if !gp.hooks[HookAgentSentence] {
			gp.mu.Unlock()
			return gp.PushFrame(ctx, frame, dir)
		}
		gp.sentenceBuf.WriteString(f.Text)
		completed := extractCompletedSentences(&gp.sentenceBuf)
		gp.mu.Unlock()

		for _, sentence := range completed {
			dec := gp.evaluate(ctx, HookAgentSentence, sentence)
			if dec.Action == GuardrailBlock {
				gp.mu.Lock()
				gp.blockedTurn = true
				gp.mu.Unlock()
				if dec.Say != "" {
					return gp.PushFrame(ctx, frames.NewTTSSpeakFrame(dec.Say), pipeline.Downstream)
				}
				return nil
			}
			if err := gp.PushFrame(ctx, frames.NewLLMTextFrame(sentence), pipeline.Downstream); err != nil {
				return err
			}
		}
		return nil

	case *frames.LLMFullResponseEndFrame:
		gp.mu.Lock()
		blocked := gp.blockedTurn
		tail := strings.TrimSpace(gp.sentenceBuf.String())
		full := strings.TrimSpace(gp.fullReplyBuf.String())
		gp.sentenceBuf.Reset()
		gp.fullReplyBuf.Reset()
		gp.blockedTurn = false
		gp.mu.Unlock()

		if blocked {
			return gp.PushFrame(ctx, frame, dir)
		}
		if gp.hooks[HookAgentSentence] && tail != "" {
			dec := gp.evaluate(ctx, HookAgentSentence, tail)
			if dec.Action == GuardrailBlock {
				if dec.Say != "" {
					_ = gp.PushFrame(ctx, frames.NewTTSSpeakFrame(dec.Say), pipeline.Downstream)
				}
				return gp.PushFrame(ctx, frame, dir)
			}
			if err := gp.PushFrame(ctx, frames.NewLLMTextFrame(tail), pipeline.Downstream); err != nil {
				return err
			}
		}
		if gp.hooks[HookAgentTurn] && full != "" {
			dec := gp.evaluate(ctx, HookAgentTurn, full)
			if dec.Action == GuardrailBlock && dec.Say != "" {
				_ = gp.PushFrame(ctx, frames.NewTTSSpeakFrame(dec.Say), pipeline.Downstream)
			}
		}
		return gp.PushFrame(ctx, frame, dir)
	}

	return gp.PushFrame(ctx, frame, dir)
}
