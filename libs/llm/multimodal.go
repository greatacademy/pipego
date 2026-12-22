package llm

import (
	"context"
	"strings"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// GeneratedImage holds the output of an ImageGenFunc synthesis request.
type GeneratedImage struct {
	URL    string
	Image  []byte
	Width  int
	Height int
	Format string
}

// ImageGenFunc generates an image from a text prompt (mirroring Pipecat's ImageGenService).
type ImageGenFunc func(ctx context.Context, prompt string) (GeneratedImage, error)

// ImageGenService processes TextFrames or custom prompt requests into URLImageRawFrames / OutputImageRawFrames.
type ImageGenService struct {
	*pipeline.BaseProcessor
	model string
	gen   ImageGenFunc
}

// NewImageGenService creates an ImageGenService processor wrapping gen.
func NewImageGenService(name, model string, gen ImageGenFunc) *ImageGenService {
	s := &ImageGenService{model: model, gen: gen}
	s.BaseProcessor = pipeline.NewBaseProcessor(name, s.handleFrame)
	return s
}

func (s *ImageGenService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream || s.gen == nil {
		return s.PushFrame(ctx, frame, dir)
	}
	tf, ok := frame.(*frames.TextFrame)
	if !ok || strings.TrimSpace(tf.Text) == "" {
		return s.PushFrame(ctx, frame, dir)
	}
	prompt := strings.TrimSpace(tf.Text)
	s.GoTurn(func(turnCtx context.Context) {
		start := time.Now()
		img, err := s.gen(turnCtx, prompt)
		if err != nil {
			if turnCtx.Err() == nil {
				_ = s.PushError(context.Background(), "image generation failed", err, false)
			}
			return
		}
		_ = s.PushFrame(turnCtx, frames.NewMetricsFrame(frames.MetricsData{
			Kind:      frames.MetricsKindProcessing,
			Processor: s.Name(),
			Model:     s.model,
			Value:     time.Since(start).Seconds(),
		}), pipeline.Downstream)
		format := img.Format
		if format == "" {
			format = "png"
		}
		_ = s.PushFrame(turnCtx, frames.NewURLImageRawFrame(img.URL, prompt, img.Image, img.Width, img.Height, format), pipeline.Downstream)
	})
	return nil
}

// VisionAnalyzeFunc inspects an image together with a question/prompt and streams text tokens.
type VisionAnalyzeFunc func(ctx context.Context, question string, img *frames.InputImageRawFrame, emitToken func(string) error) error

// VisionService answers questions about inbound InputImageRawFrames / UserImageRequestFrames,
// mirroring Pipecat's VisionService base class.
type VisionService struct {
	*pipeline.BaseProcessor
	model   string
	analyze VisionAnalyzeFunc
	lastImg *frames.InputImageRawFrame
}

// NewVisionService creates a VisionService processor wrapping analyze.
func NewVisionService(name, model string, analyze VisionAnalyzeFunc) *VisionService {
	v := &VisionService{model: model, analyze: analyze}
	v.BaseProcessor = pipeline.NewBaseProcessor(name, v.handleFrame)
	return v
}

func (v *VisionService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return v.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputImageRawFrame:
		cp := *f
		v.lastImg = &cp
		return v.PushFrame(ctx, frame, dir)
	case *frames.UserImageRequestFrame:
		if v.analyze == nil || v.lastImg == nil {
			return v.PushFrame(ctx, frame, dir)
		}
		img := v.lastImg
		q := f.Question
		v.GoTurn(func(turnCtx context.Context) {
			_ = v.PushFrame(turnCtx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
			err := v.analyze(turnCtx, q, img, func(tok string) error {
				return v.PushFrame(turnCtx, frames.NewLLMTextFrame(tok), pipeline.Downstream)
			})
			_ = v.PushFrame(turnCtx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
			if err != nil && turnCtx.Err() == nil {
				_ = v.PushError(context.Background(), "vision analysis failed", err, false)
			}
		})
		return nil
	default:
		return v.PushFrame(ctx, frame, dir)
	}
}

// ExternalAgentRunner abstracts an external agent framework (analogous to Pipecat's
// LangChainProcessor / StrandsAgentsProcessor) accepting user input or Context history
// and streaming response chunks.
type ExternalAgentRunner func(ctx context.Context, sessionID string, input string, history []Message, emit func(chunk string) error) error

// AgentFrameworkProcessor bridges an external agent runtime (LangGraph/ADK/Eino/custom)
// into a PipeGo pipeline with turn-scoped cancellation on InterruptionFrame.
type AgentFrameworkProcessor struct {
	*pipeline.BaseProcessor
	sessionID string
	runner    ExternalAgentRunner
}

// NewAgentFrameworkProcessor creates an AgentFrameworkProcessor.
func NewAgentFrameworkProcessor(name, sessionID string, runner ExternalAgentRunner) *AgentFrameworkProcessor {
	p := &AgentFrameworkProcessor{sessionID: sessionID, runner: runner}
	p.BaseProcessor = pipeline.NewBaseProcessor(name, p.handleFrame)
	return p
}

func (p *AgentFrameworkProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream || p.runner == nil {
		return p.PushFrame(ctx, frame, dir)
	}
	var input string
	var history []Message
	switch f := frame.(type) {
	case *ContextFrame:
		history = f.Context.Messages()
		for i := len(history) - 1; i >= 0; i-- {
			if history[i].Role == RoleUser {
				input = history[i].Content
				break
			}
		}
	case *frames.TranscriptionFrame:
		input = f.Text
	default:
		return p.PushFrame(ctx, frame, dir)
	}
	if strings.TrimSpace(input) == "" && len(history) == 0 {
		return nil
	}
	p.GoTurn(func(turnCtx context.Context) {
		_ = p.PushFrame(turnCtx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		err := p.runner(turnCtx, p.sessionID, input, history, func(chunk string) error {
			if chunk == "" {
				return nil
			}
			return p.PushFrame(turnCtx, frames.NewLLMTextFrame(chunk), pipeline.Downstream)
		})
		_ = p.PushFrame(turnCtx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		if err != nil && turnCtx.Err() == nil {
			_ = p.PushError(context.Background(), "external agent failed", err, false)
		}
	})
	return nil
}
