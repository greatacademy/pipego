package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// InterruptPolicy determines how Processor reacts when the user speaks over
// (barges in on) an active harness run.
type InterruptPolicy string

const (
	// InterruptSteer keeps the running tool/agent loop alive while PipeGo's
	// output transport flushes unplayed TTS audio; the user's next transcription
	// is injected via Session.Steer for natural mid-flight course correction.
	InterruptSteer InterruptPolicy = "steer"

	// InterruptAbort immediately calls Session.Abort when InterruptionFrame arrives.
	InterruptAbort InterruptPolicy = "abort"

	// InterruptFollowUp lets the active run complete and queues the next user
	// transcription via Session.FollowUp.
	InterruptFollowUp InterruptPolicy = "follow_up"
)

// ProcessorConfig configures a Mode A (inline) harness pipeline.Processor.
type ProcessorConfig struct {
	// Name sets the processor name (default "HarnessProcessor").
	Name string

	// InterruptPolicy controls barge-in handling (default InterruptSteer).
	InterruptPolicy InterruptPolicy

	// EmitRTVIEvents forwards structured `agent.*` events (thinking, tools,
	// bash output, UI dialogs) downstream as TransportMessageUrgentFrames so
	// RTVI/Desktop UIs stay synchronized in real time. Default true when nil.
	EmitRTVIEvents *bool

	// TextFilter optionally transforms assistant text deltas before pushing
	// LLMTextFrame downstream (e.g. stripping fenced code blocks for speech).
	TextFilter func(delta string) string

	// OnEvent optionally observes every normalized Event from the Session.
	OnEvent func(Event)

	// CloseSessionOnStop closes the underlying Session when the processor stops.
	CloseSessionOnStop bool
}

// Processor implements Mode A: an inline PipeGo pipeline.Processor that drives
// an Agent Harness Session directly in place of an LLMService.
type Processor struct {
	*pipeline.BaseProcessor

	session        Session
	cfg            ProcessorConfig
	emitRTVIEvents bool

	mu            sync.Mutex
	active        bool
	inResponse    bool
	pendingImages []ImageInput

	stopOnce sync.Once
	stopCh   chan struct{}
	pumpDone chan struct{}
}

// NewProcessor creates an inline Mode A Processor wrapping session.
func NewProcessor(session Session, cfg ProcessorConfig) *Processor {
	if cfg.Name == "" {
		cfg.Name = "HarnessProcessor"
	}
	if cfg.InterruptPolicy == "" {
		cfg.InterruptPolicy = InterruptSteer
	}
	emitRTVI := true
	if cfg.EmitRTVIEvents != nil {
		emitRTVI = *cfg.EmitRTVIEvents
	}
	p := &Processor{
		session:        session,
		cfg:            cfg,
		emitRTVIEvents: emitRTVI,
		stopCh:         make(chan struct{}),
		pumpDone:       make(chan struct{}),
	}
	p.BaseProcessor = pipeline.NewBaseProcessor(cfg.Name, p.handleFrame)
	return p
}

// Session returns the underlying harness Session.
func (p *Processor) Session() Session { return p.session }

// Start begins pumping harness events into the pipeline.
func (p *Processor) Start(ctx context.Context) error {
	if err := p.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	go p.pumpEvents(ctx)
	return nil
}

// Stop halts event pumping and optionally closes the harness Session.
func (p *Processor) Stop(ctx context.Context) error {
	p.stopOnce.Do(func() { close(p.stopCh) })
	if p.cfg.CloseSessionOnStop && p.session != nil {
		_ = p.session.Close()
	}
	<-p.pumpDone
	return p.BaseProcessor.Stop(ctx)
}

func (p *Processor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return p.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.InputImageRawFrame:
		if len(f.Image) > 0 {
			mime := "image/jpeg"
			if strings.Contains(strings.ToLower(f.Format), "png") {
				mime = "image/png"
			} else if strings.HasPrefix(f.Format, "image/") {
				mime = f.Format
			}
			cp := make([]byte, len(f.Image))
			copy(cp, f.Image)
			p.mu.Lock()
			// Keep at most 4 recent multimodal frames queued for the next turn.
			if len(p.pendingImages) >= 4 {
				p.pendingImages = p.pendingImages[1:]
			}
			p.pendingImages = append(p.pendingImages, ImageInput{Data: cp, MIMEType: mime})
			p.mu.Unlock()
		}
		return p.PushFrame(ctx, frame, dir)

	case *frames.InterruptionFrame:
		if p.cfg.InterruptPolicy == InterruptAbort && p.session != nil {
			p.mu.Lock()
			running := p.active
			p.mu.Unlock()
			if running {
				p.Go(func() {
					_ = p.session.Abort(context.Background())
				})
			}
		}
		return p.PushFrame(ctx, frame, dir)

	case *frames.TranscriptionFrame:
		text := strings.TrimSpace(f.Text)
		if text == "" || p.session == nil {
			return p.PushFrame(ctx, frame, dir)
		}
		p.dispatchUserText(text)
		return nil

	case *frames.TextFrame:
		// Allow direct text injection (e.g. RTVI client text input) as well.
		text := strings.TrimSpace(f.Text)
		if text == "" || p.session == nil {
			return p.PushFrame(ctx, frame, dir)
		}
		p.dispatchUserText(text)
		return nil

	default:
		return p.PushFrame(ctx, frame, dir)
	}
}

func (p *Processor) dispatchUserText(text string) {
	p.mu.Lock()
	running := p.active
	imgs := p.pendingImages
	p.pendingImages = nil
	if !running {
		p.active = true
	}
	p.mu.Unlock()

	p.Go(func() {
		ctx := context.Background()
		var err error
		if running {
			switch p.cfg.InterruptPolicy {
			case InterruptSteer:
				err = p.session.Steer(ctx, text, imgs)
			case InterruptFollowUp:
				err = p.session.FollowUp(ctx, text, imgs)
			case InterruptAbort:
				_ = p.session.Abort(ctx)
				err = p.session.Prompt(ctx, text, &PromptOptions{Images: imgs})
			}
		} else {
			err = p.session.Prompt(ctx, text, &PromptOptions{Images: imgs})
		}
		if err != nil {
			p.mu.Lock()
			if !running {
				p.active = false
			}
			p.mu.Unlock()
			_ = p.PushFrame(ctx, frames.NewErrorFrame(fmt.Sprintf("harness prompt failed: %v", err), err, false), pipeline.Upstream)
		}
	})
}

func (p *Processor) pumpEvents(ctx context.Context) {
	defer close(p.pumpDone)
	if p.session == nil {
		return
	}
	events := p.session.Events()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			p.handleEvent(ctx, ev)
		}
	}
}

func (p *Processor) handleEvent(ctx context.Context, ev Event) {
	if p.cfg.OnEvent != nil {
		p.cfg.OnEvent(ev)
	}

	if p.emitRTVIEvents {
		if msg, ok := EventToRTVI(ev); ok {
			_ = p.PushFrame(ctx, frames.NewTransportMessageUrgentFrame(msg), pipeline.Downstream)
		}
	}

	switch ev.Type {
	case EventAgentStart:
		p.mu.Lock()
		p.active = true
		if !p.inResponse {
			p.inResponse = true
			p.mu.Unlock()
			_ = p.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		} else {
			p.mu.Unlock()
		}

	case EventTextDelta:
		delta := ev.Text
		if p.cfg.TextFilter != nil {
			delta = p.cfg.TextFilter(delta)
		}
		if delta == "" {
			return
		}
		p.mu.Lock()
		needStart := !p.inResponse
		if needStart {
			p.inResponse = true
		}
		p.mu.Unlock()
		if needStart {
			_ = p.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		}
		_ = p.PushFrame(ctx, frames.NewLLMTextFrame(delta), pipeline.Downstream)

	case EventToolStart:
		var args map[string]any
		if len(ev.ToolArgs) > 0 {
			_ = json.Unmarshal(ev.ToolArgs, &args)
		}
		_ = p.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(ev.ToolName, ev.ToolCallID, args), pipeline.Downstream)

	case EventToolEnd:
		_ = p.PushFrame(ctx, frames.NewFunctionCallResultFrame(ev.ToolName, ev.ToolCallID, nil, ev.ToolResult, false), pipeline.Downstream)

	case EventAgentSettled:
		p.mu.Lock()
		p.active = false
		needEnd := p.inResponse
		p.inResponse = false
		p.mu.Unlock()
		if needEnd {
			_ = p.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}

	case EventError:
		_ = p.PushFrame(ctx, frames.NewErrorFrame(ev.Error, fmt.Errorf("%s", ev.Error), false), pipeline.Upstream)

	case EventAgentEnd, EventTurnStart, EventTurnEnd, EventTextStart, EventTextEnd,
		EventThinkingStart, EventThinkingDelta, EventThinkingEnd,
		EventToolUpdate, EventBashUpdate, EventQueueUpdate,
		EventCompactionStart, EventCompactionEnd, EventUIRequest, EventSessionInfo:
	}
}
