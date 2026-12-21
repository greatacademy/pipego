package llm

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// WaitReassuranceProcessor monitors in-flight FunctionCallInProgressFrames and
// pushes a polite reassurance TTSSpeakFrame if a tool takes longer than delay.
type WaitReassuranceProcessor struct {
	*pipeline.BaseProcessor
	delay   time.Duration
	message string

	mu     sync.Mutex
	timers map[string]*time.Timer
}

// NewWaitReassuranceProcessor creates a WaitReassuranceProcessor.
func NewWaitReassuranceProcessor(delay time.Duration, message string) *WaitReassuranceProcessor {
	if delay <= 0 {
		delay = 2 * time.Second
	}
	if message == "" {
		message = "One moment while I check that for you."
	}
	p := &WaitReassuranceProcessor{
		delay:   delay,
		message: message,
		timers:  make(map[string]*time.Timer),
	}
	p.BaseProcessor = pipeline.NewBaseProcessor("WaitReassuranceProcessor", p.handleFrame)
	return p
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
			t := time.AfterFunc(p.delay, func() {
				p.cancelTimer(callID)
				_ = p.PushFrame(context.Background(), frames.NewTTSSpeakFrame(p.message), pipeline.Downstream)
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

// IVRNavigator watches inbound TranscriptionFrames from an automated phone tree
// and emits the matching DTMFOutputFrame automatically.
type IVRNavigator struct {
	*pipeline.BaseProcessor
	rules []IVRRule
}

// NewIVRNavigator creates an IVRNavigator processor with the given menu rules.
func NewIVRNavigator(rules ...IVRRule) *IVRNavigator {
	nav := &IVRNavigator{rules: append([]IVRRule(nil), rules...)}
	nav.BaseProcessor = pipeline.NewBaseProcessor("IVRNavigator", nav.handleFrame)
	return nav
}

func (n *IVRNavigator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if err := n.PushFrame(ctx, frame, dir); err != nil {
		return err
	}
	if dir != pipeline.Downstream {
		return nil
	}
	if tf, ok := frame.(*frames.TranscriptionFrame); ok {
		lower := strings.ToLower(tf.Text)
		for _, r := range n.rules {
			if r.PromptContains != "" && strings.Contains(lower, strings.ToLower(r.PromptContains)) {
				return n.PushFrame(ctx, frames.NewDTMFOutputFrame(r.Digit), pipeline.Downstream)
			}
		}
	}
	return nil
}
