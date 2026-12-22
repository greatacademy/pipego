package llm

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// ReassuranceOption configures a WaitReassuranceProcessor.
type ReassuranceOption func(*WaitReassuranceProcessor)

// WithReassurancePhrases configures rotating reassurance phrases so consecutive
// slow tool calls do not repeat the exact same sentence.
func WithReassurancePhrases(phrases ...string) ReassuranceOption {
	return func(p *WaitReassuranceProcessor) {
		if len(phrases) > 0 {
			p.phrases = append([]string(nil), phrases...)
		}
	}
}

// WithReassuranceGenerator attaches a dynamic LLM phrase generator contextualized
// by the in-flight tool name and arguments.
func WithReassuranceGenerator(fn func(ctx context.Context, toolName string, args map[string]any) (string, error)) ReassuranceOption {
	return func(p *WaitReassuranceProcessor) { p.generator = fn }
}

// WaitReassuranceProcessor monitors in-flight FunctionCallInProgressFrames and
// pushes a polite contextual reassurance TTSSpeakFrame if a tool takes longer than delay.
type WaitReassuranceProcessor struct {
	*pipeline.BaseProcessor
	delay     time.Duration
	phrases   []string
	generator func(ctx context.Context, toolName string, args map[string]any) (string, error)
	phraseIdx atomic.Uint64

	mu     sync.Mutex
	timers map[string]*time.Timer
}

// NewWaitReassuranceProcessor creates a WaitReassuranceProcessor.
func NewWaitReassuranceProcessor(delay time.Duration, message string, opts ...ReassuranceOption) *WaitReassuranceProcessor {
	if delay <= 0 {
		delay = 2 * time.Second
	}
	if message == "" {
		message = "One moment while I check that for you."
	}
	p := &WaitReassuranceProcessor{
		delay:   delay,
		phrases: []string{message},
		timers:  make(map[string]*time.Timer),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.BaseProcessor = pipeline.NewBaseProcessor("WaitReassuranceProcessor", p.handleFrame)
	return p
}

func (p *WaitReassuranceProcessor) nextPhrase(ctx context.Context, toolName string, args map[string]any) string {
	if p.generator != nil {
		if gen, err := p.generator(ctx, toolName, args); err == nil && strings.TrimSpace(gen) != "" {
			return strings.TrimSpace(gen)
		}
	}
	idx := int(p.phraseIdx.Add(1)-1) % len(p.phrases)
	return p.phrases[idx]
}

func (p *WaitReassuranceProcessor) cancelTimer(id string) {
	p.mu.Lock()
	if t, ok := p.timers[id]; ok {
		t.Stop()
		delete(p.timers, id)
	}
	p.mu.Unlock()
}

func (p *WaitReassuranceProcessor) cancelAll() {
	p.mu.Lock()
	for id, t := range p.timers {
		t.Stop()
		delete(p.timers, id)
	}
	p.mu.Unlock()
}

func (p *WaitReassuranceProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		switch f := frame.(type) {
		case *frames.FunctionCallInProgressFrame:
			callID := f.ToolCallID
			toolName := f.FunctionName
			toolArgs := f.Arguments
			t := time.AfterFunc(p.delay, func() {
				p.cancelTimer(callID)
				msg := p.nextPhrase(context.Background(), toolName, toolArgs)
				_ = p.PushFrame(context.Background(), frames.NewTTSSpeakFrame(msg), pipeline.Downstream)
			})
			p.mu.Lock()
			p.timers[callID] = t
			p.mu.Unlock()
		case *frames.FunctionCallResultFrame:
			p.cancelTimer(f.ToolCallID)
		case *frames.InterruptionFrame, *frames.EndFrame, *frames.CancelFrame:
			p.cancelAll()
		}
	}
	return p.PushFrame(ctx, frame, dir)
}

// IVRRule maps a menu prompt substring to the DTMF digit to press.
type IVRRule struct {
	PromptContains string
	Digit          string
}

// IVRDecisionFunc inspects the IVR goal and transcript history, returning XML-tagged
// decisions matching Pipecat's IVRNavigator convention:
//   - `<mode>ivr</mode>` or `<mode>conversation</mode>`
//   - `<ivr>1</ivr>` (DTMF digit sequence), `<ivr>wait</ivr>`, `<ivr>completed</ivr>`, `<ivr>stuck</ivr>`
//   - or spoken response text when an IVR asks a voice question.
type IVRDecisionFunc func(ctx context.Context, goal string, history []Message) (string, error)

var (
	ivrTagRe  = regexp.MustCompile(`(?is)<ivr>\s*(.*?)\s*</ivr>`)
	modeTagRe = regexp.MustCompile(`(?is)<mode>\s*(.*?)\s*</mode>`)
)

// IVRNavigator navigates automated phone trees using either deterministic IVRRules
// or an LLM-driven IVRDecisionFunc, emitting DTMFOutputFrames, TTSSpeakFrames,
// IVRStatusFrames, and VADParamsUpdateFrames (lengthening VAD stop_secs during IVR menus
// and restoring normal conversation stop_secs once a human answers).
type IVRNavigator struct {
	*pipeline.BaseProcessor
	rules         []IVRRule
	goal          string
	decider       IVRDecisionFunc
	ivrStopSecs   float64
	convoStopSecs float64

	mu        sync.Mutex
	history   []Message
	inIVRMode bool
	completed bool
}

// NewIVRNavigator creates a rule-based IVRNavigator processor.
func NewIVRNavigator(rules ...IVRRule) *IVRNavigator {
	nav := &IVRNavigator{
		rules:         append([]IVRRule(nil), rules...),
		ivrStopSecs:   2.0,
		convoStopSecs: 0.8,
	}
	nav.BaseProcessor = pipeline.NewBaseProcessor("IVRNavigator", nav.handleFrame)
	return nav
}

// NewGoalIVRNavigator creates an LLM-driven goal-oriented IVRNavigator matching Pipecat's IVRNavigator.
func NewGoalIVRNavigator(goal string, decider IVRDecisionFunc, rules ...IVRRule) *IVRNavigator {
	nav := NewIVRNavigator(rules...)
	nav.goal = goal
	nav.decider = decider
	return nav
}

// SetVADStopSecs overrides the VAD StopSecs emitted when entering IVR mode vs live conversation mode.
func (n *IVRNavigator) SetVADStopSecs(ivrStopSecs, conversationStopSecs float64) {
	n.mu.Lock()
	if ivrStopSecs > 0 {
		n.ivrStopSecs = ivrStopSecs
	}
	if conversationStopSecs > 0 {
		n.convoStopSecs = conversationStopSecs
	}
	n.mu.Unlock()
}

func (n *IVRNavigator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if err := n.PushFrame(ctx, frame, dir); err != nil {
		return err
	}
	if dir != pipeline.Downstream {
		return nil
	}
	tf, ok := frame.(*frames.TranscriptionFrame)
	if !ok || strings.TrimSpace(tf.Text) == "" {
		return nil
	}

	n.mu.Lock()
	if n.completed {
		n.mu.Unlock()
		return nil
	}
	n.history = append(n.history, Message{Role: RoleUser, Content: tf.Text})
	histCopy := append([]Message(nil), n.history...)
	decider := n.decider
	goal := n.goal
	n.mu.Unlock()

	// 1. Deterministic fast-path rules.
	lower := strings.ToLower(tf.Text)
	for _, r := range n.rules {
		if r.PromptContains != "" && strings.Contains(lower, strings.ToLower(r.PromptContains)) {
			n.enterIVRIfNeeded(ctx)
			return n.emitDTMFSequence(ctx, r.Digit)
		}
	}

	// 2. LLM goal-based IVR classifier/navigator.
	if decider == nil {
		return nil
	}
	decision, err := decider(ctx, goal, histCopy)
	if err != nil || strings.TrimSpace(decision) == "" {
		return err
	}

	n.mu.Lock()
	n.history = append(n.history, Message{Role: RoleAssistant, Content: decision})
	n.mu.Unlock()

	if mm := modeTagRe.FindStringSubmatch(decision); len(mm) == 2 {
		switch strings.ToLower(strings.TrimSpace(mm[1])) {
		case "ivr":
			n.enterIVRIfNeeded(ctx)
		case "conversation", "human":
			return n.completeIVR(ctx, frames.IVRStatusCompleted, "human conversation detected")
		}
	}

	if im := ivrTagRe.FindStringSubmatch(decision); len(im) == 2 {
		cmd := strings.TrimSpace(im[1])
		switch strings.ToLower(cmd) {
		case "wait":
			n.enterIVRIfNeeded(ctx)
			return n.PushFrame(ctx, frames.NewIVRStatusFrame(frames.IVRStatusWait, tf.Text), pipeline.Downstream)
		case "completed", "complete":
			return n.completeIVR(ctx, frames.IVRStatusCompleted, goal)
		case "stuck":
			return n.completeIVR(ctx, frames.IVRStatusStuck, tf.Text)
		default:
			n.enterIVRIfNeeded(ctx)
			return n.emitDTMFSequence(ctx, cmd)
		}
	}

	spoken := strings.TrimSpace(ivrTagRe.ReplaceAllString(modeTagRe.ReplaceAllString(decision, ""), ""))
	if spoken != "" {
		n.enterIVRIfNeeded(ctx)
		return n.PushFrame(ctx, frames.NewTTSSpeakFrame(spoken), pipeline.Downstream)
	}
	return nil
}

func (n *IVRNavigator) enterIVRIfNeeded(ctx context.Context) {
	n.mu.Lock()
	already := n.inIVRMode
	n.inIVRMode = true
	stopSecs := n.ivrStopSecs
	n.mu.Unlock()
	if !already {
		_ = n.PushFrame(ctx, frames.NewIVRStatusFrame(frames.IVRStatusDetected, n.goal), pipeline.Downstream)
		_ = n.PushFrame(ctx, frames.NewVADParamsUpdateFrame(stopSecs), pipeline.Upstream)
		_ = n.PushFrame(ctx, frames.NewVADParamsUpdateFrame(stopSecs), pipeline.Downstream)
	}
}

func (n *IVRNavigator) completeIVR(ctx context.Context, status frames.IVRStatus, detail string) error {
	n.mu.Lock()
	n.completed = true
	wasIVR := n.inIVRMode
	n.inIVRMode = false
	stopSecs := n.convoStopSecs
	n.mu.Unlock()

	if wasIVR {
		_ = n.PushFrame(ctx, frames.NewVADParamsUpdateFrame(stopSecs), pipeline.Upstream)
		_ = n.PushFrame(ctx, frames.NewVADParamsUpdateFrame(stopSecs), pipeline.Downstream)
	}
	return n.PushFrame(ctx, frames.NewIVRStatusFrame(status, detail), pipeline.Downstream)
}

func (n *IVRNavigator) emitDTMFSequence(ctx context.Context, digits string) error {
	for _, r := range digits {
		ch := string(r)
		if ch == " " || ch == "," || ch == "-" {
			continue
		}
		if err := n.PushFrame(ctx, frames.NewDTMFOutputFrame(ch), pipeline.Downstream); err != nil {
			return err
		}
	}
	return nil
}
