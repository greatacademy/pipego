package llm

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// StreamPacerConfig configures an audio-budget-aware SentenceStreamPacer
// (inspired by LiveKit Agents' tts/stream_pacer.py).
type StreamPacerConfig struct {
	// MinRemainingAudio triggers flushing buffered sentences once remaining
	// unplayed output audio drops at or below this threshold (default 5s).
	MinRemainingAudio time.Duration
	// MaxTextLength forces a flush once buffered text reaches this rune count (default 300).
	MaxTextLength int
	// RemainingAudio returns the current unplayed audio duration queued in the
	// output transport (e.g. BaseOutputTransport.RemainingAudioDuration).
	RemainingAudio func() time.Duration
}

// SentenceStreamPacer sits between an LLM and a TTS service. It flushes the
// first sentence immediately for minimal time-to-first-audio, then batches
// subsequent sentences until remaining playback audio drops below MinRemainingAudio
// or buffered text reaches MaxTextLength—saving TTS cost on mid-turn interruptions
// and improving prosody with richer multi-sentence context.
type SentenceStreamPacer struct {
	*pipeline.BaseProcessor
	cfg StreamPacerConfig

	mu          sync.Mutex
	firstSent   bool
	sentenceBuf strings.Builder
	pending     strings.Builder
}

// NewSentenceStreamPacer creates a SentenceStreamPacer processor.
func NewSentenceStreamPacer(cfg StreamPacerConfig) *SentenceStreamPacer {
	if cfg.MinRemainingAudio <= 0 {
		cfg.MinRemainingAudio = 5 * time.Second
	}
	if cfg.MaxTextLength <= 0 {
		cfg.MaxTextLength = 300
	}
	p := &SentenceStreamPacer{cfg: cfg}
	p.BaseProcessor = pipeline.NewBaseProcessor("SentenceStreamPacer", p.handleFrame)
	return p
}

func (p *SentenceStreamPacer) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return p.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		p.mu.Lock()
		p.firstSent = false
		p.sentenceBuf.Reset()
		p.pending.Reset()
		p.mu.Unlock()
		return p.PushFrame(ctx, frame, dir)

	case *frames.LLMFullResponseStartFrame:
		p.mu.Lock()
		p.firstSent = false
		p.sentenceBuf.Reset()
		p.pending.Reset()
		p.mu.Unlock()
		return p.PushFrame(ctx, frame, dir)

	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return p.PushFrame(ctx, frame, dir)
		}
		return p.consumeText(ctx, f.Text)

	case *frames.LLMFullResponseEndFrame:
		if err := p.flushAll(ctx); err != nil {
			return err
		}
		return p.PushFrame(ctx, frame, dir)

	default:
		return p.PushFrame(ctx, frame, dir)
	}
}

func (p *SentenceStreamPacer) consumeText(ctx context.Context, chunk string) error {
	p.mu.Lock()
	p.sentenceBuf.WriteString(chunk)
	completed := extractCompletedSentences(&p.sentenceBuf)
	var toEmit []string
	for _, s := range completed {
		if !p.firstSent {
			p.firstSent = true
			toEmit = append(toEmit, s)
			continue
		}
		if p.pending.Len() > 0 {
			p.pending.WriteByte(' ')
		}
		p.pending.WriteString(s)

		lowAudio := p.cfg.RemainingAudio == nil || p.cfg.RemainingAudio() <= p.cfg.MinRemainingAudio
		if lowAudio || len([]rune(p.pending.String())) >= p.cfg.MaxTextLength {
			toEmit = append(toEmit, strings.TrimSpace(p.pending.String()))
			p.pending.Reset()
		}
	}
	p.mu.Unlock()

	for _, text := range toEmit {
		if text == "" {
			continue
		}
		if err := p.PushFrame(ctx, frames.NewLLMTextFrame(text), pipeline.Downstream); err != nil {
			return err
		}
	}
	return nil
}

func (p *SentenceStreamPacer) flushAll(ctx context.Context) error {
	p.mu.Lock()
	tail := strings.TrimSpace(p.sentenceBuf.String())
	p.sentenceBuf.Reset()
	if tail != "" {
		if p.pending.Len() > 0 {
			p.pending.WriteByte(' ')
		}
		p.pending.WriteString(tail)
	}
	text := strings.TrimSpace(p.pending.String())
	p.pending.Reset()
	p.firstSent = false
	p.mu.Unlock()

	if text == "" {
		return nil
	}
	return p.PushFrame(ctx, frames.NewLLMTextFrame(text), pipeline.Downstream)
}

func extractCompletedSentences(buf *strings.Builder) []string {
	raw := buf.String()
	var out []string
	start := 0
	for i, r := range raw {
		switch r {
		case '.', '!', '?', '。', '！', '？':
			end := i + len(string(r))
			seg := strings.TrimSpace(raw[start:end])
			if seg != "" {
				out = append(out, seg)
			}
			start = end
		}
	}
	if start > 0 {
		rem := raw[start:]
		buf.Reset()
		buf.WriteString(rem)
	}
	return out
}
