package llm

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SynthesizeFunc synthesizes one complete sentence and invokes emitAudio for each PCM chunk.
type SynthesizeFunc func(ctx context.Context, text string, emitAudio func(pcm []byte) error) error

// BaseTTSService aggregates streamed LLMTextFrames into complete sentences before
// invoking a provider's SynthesizeFunc, tracks TTFB metrics, emits TTSTextFrames,
// and cleanly cancels synthesis on InterruptionFrame.
type BaseTTSService struct {
	*pipeline.BaseProcessor

	model      string
	sampleRate int
	synth      SynthesizeFunc

	mu  sync.Mutex
	buf strings.Builder
}

// NewBaseTTSService creates a BaseTTSService wrapping synth.
func NewBaseTTSService(name, model string, sampleRate int, synth SynthesizeFunc) *BaseTTSService {
	if sampleRate <= 0 {
		sampleRate = 24000
	}
	s := &BaseTTSService{
		model:      model,
		sampleRate: sampleRate,
		synth:      synth,
	}
	s.BaseProcessor = pipeline.NewBaseProcessor(name, s.handleFrame)
	return s
}

func (s *BaseTTSService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		s.mu.Lock()
		s.buf.Reset()
		s.mu.Unlock()
		return s.PushFrame(ctx, frame, dir)
	case *frames.TTSSpeakFrame:
		if strings.TrimSpace(f.Text) != "" {
			s.dispatchSentence(f.Text)
		}
		return nil
	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return s.PushFrame(ctx, frame, dir)
		}
		sentences := s.pushToken(f.Text)
		for _, sent := range sentences {
			s.dispatchSentence(sent)
		}
		return nil
	case *frames.LLMFullResponseEndFrame:
		if rem := s.flushBuffer(); rem != "" {
			s.dispatchSentence(rem)
		}
		return s.PushFrame(ctx, frame, dir)
	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *BaseTTSService) pushToken(token string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.WriteString(token)
	var out []string
	for {
		cur := s.buf.String()
		idx := findSentenceEnd(cur)
		if idx < 0 {
			break
		}
		sent := strings.TrimSpace(cur[:idx])
		rest := cur[idx:]
		s.buf.Reset()
		s.buf.WriteString(rest)
		if sent != "" {
			out = append(out, sent)
		}
	}
	return out
}

func (s *BaseTTSService) flushBuffer() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	rem := strings.TrimSpace(s.buf.String())
	s.buf.Reset()
	return rem
}

func findSentenceEnd(s string) int {
	for i, r := range s {
		if r == '。' || r == '！' || r == '？' {
			return i + len(string(r))
		}
		if r == '.' || r == '!' || r == '?' {
			nextIdx := i + 1
			if nextIdx < len(s) && (s[nextIdx] == ' ' || s[nextIdx] == '\n') {
				return nextIdx
			}
		}
	}
	return -1
}

func (s *BaseTTSService) dispatchSentence(sentence string) {
	if s.synth == nil {
		return
	}
	s.GoTurn(func(turnCtx context.Context) {
		start := time.Now()
		gotFirst := false
		_ = s.PushFrame(turnCtx, frames.NewTTSStartedFrame(""), pipeline.Downstream)
		_ = s.PushFrame(turnCtx, frames.NewTTSTextFrame(sentence), pipeline.Downstream)
		err := s.synth(turnCtx, sentence, func(pcm []byte) error {
			if !gotFirst {
				gotFirst = true
				_ = s.PushFrame(turnCtx, frames.NewMetricsFrame(frames.MetricsData{
					Kind:      frames.MetricsKindTTFB,
					Processor: s.Name(),
					Model:     s.model,
					Value:     time.Since(start).Seconds(),
				}), pipeline.Downstream)
			}
			return s.PushFrame(turnCtx, frames.NewTTSAudioRawFrame(pcm, s.sampleRate, 1), pipeline.Downstream)
		})
		_ = s.PushFrame(turnCtx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
		if err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "tts synthesis failed", err, false)
		}
	})
}

// WordTimestamp records when a spoken word starts during TTS playback.
type WordTimestamp struct {
	Word  string
	Start time.Duration
}

// WordTimestampTracker tracks word-level playback timestamps so interruptions
// can truncate assistant context to only the words actually heard by the user.
type WordTimestampTracker struct {
	mu    sync.Mutex
	words []WordTimestamp
}

// NewWordTimestampTracker creates an empty WordTimestampTracker.
func NewWordTimestampTracker() *WordTimestampTracker {
	return &WordTimestampTracker{}
}

// Add appends word timestamps for the current utterance.
func (w *WordTimestampTracker) Add(ts ...WordTimestamp) {
	w.mu.Lock()
	w.words = append(w.words, ts...)
	w.mu.Unlock()
}

// SpokenUntil returns all words whose Start timestamp is <= played.
func (w *WordTimestampTracker) SpokenUntil(played time.Duration) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var spoken []string
	for _, wt := range w.words {
		if wt.Start <= played {
			spoken = append(spoken, wt.Word)
		}
	}
	return strings.Join(spoken, " ")
}

// Reset clears tracked word timestamps for the next turn.
func (w *WordTimestampTracker) Reset() {
	w.mu.Lock()
	w.words = w.words[:0]
	w.mu.Unlock()
}
