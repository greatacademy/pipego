package llm

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SynthesizeFunc synthesizes one complete sentence and invokes emitAudio for each PCM chunk.
type SynthesizeFunc func(ctx context.Context, text string, emitAudio func(pcm []byte) error) error

// BaseTTSOption configures a BaseTTSService.
type BaseTTSOption func(*BaseTTSService)

// WithTTSExpressionAdapter attaches an ExpressionAdapter to translate universal `<tag>` markup
// into provider-native expressive cues before synthesis.
func WithTTSExpressionAdapter(adapter *ExpressionAdapter) BaseTTSOption {
	return func(s *BaseTTSService) { s.exprAdapter = adapter }
}

// WithTTSTextTransform attaches a spoken-text formatter (e.g. libs/text DefaultVoiceFormatter)
// applied to each aggregated sentence prior to synthesis.
func WithTTSTextTransform(fn func(string) string) BaseTTSOption {
	return func(s *BaseTTSService) { s.textTransform = fn }
}

// BaseTTSService aggregates streamed LLMTextFrames into complete sentences (handling
// common abbreviations and decimals), applies optional spoken transforms and expressive
// tag adaptation, synthesizes sentences in strict FIFO order per turn, tracks TTFB metrics,
// emits TTSTextFrames and TTSWordTimestampsFrames, and cancels cleanly on InterruptionFrame.
type BaseTTSService struct {
	*pipeline.BaseProcessor

	model         string
	sampleRate    int
	synth         SynthesizeFunc
	exprAdapter   *ExpressionAdapter
	textTransform func(string) string

	mu     sync.Mutex
	buf    strings.Builder
	sentCh chan string
}

// NewBaseTTSService creates a BaseTTSService wrapping synth.
func NewBaseTTSService(name, model string, sampleRate int, synth SynthesizeFunc, opts ...BaseTTSOption) *BaseTTSService {
	if sampleRate <= 0 {
		sampleRate = 24000
	}
	s := &BaseTTSService{
		model:      model,
		sampleRate: sampleRate,
		synth:      synth,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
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
		s.sentCh = nil
		s.mu.Unlock()
		return s.PushFrame(ctx, frame, dir)
	case *frames.TTSSpeakFrame:
		if strings.TrimSpace(f.Text) != "" {
			s.enqueueSentence(f.Text)
		}
		return nil
	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return s.PushFrame(ctx, frame, dir)
		}
		sentences := s.pushToken(f.Text)
		for _, sent := range sentences {
			s.enqueueSentence(sent)
		}
		return nil
	case *frames.LLMFullResponseEndFrame:
		if rem := s.flushBuffer(); rem != "" {
			s.enqueueSentence(rem)
		}
		return s.PushFrame(ctx, frame, dir)
	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *BaseTTSService) enqueueSentence(rawSentence string) {
	if s.synth == nil {
		return
	}
	s.mu.Lock()
	ch := s.sentCh
	if ch == nil {
		ch = make(chan string, 64)
		s.sentCh = ch
		s.GoTurn(func(turnCtx context.Context) {
			s.runTurnWorker(turnCtx, ch)
		})
	}
	s.mu.Unlock()

	select {
	case ch <- rawSentence:
	default:
	}
}

func (s *BaseTTSService) runTurnWorker(turnCtx context.Context, ch <-chan string) {
	for {
		select {
		case <-turnCtx.Done():
			return
		case rawSentence, ok := <-ch:
			if !ok {
				return
			}
			s.synthesizeOne(turnCtx, rawSentence)
		}
	}
}

func (s *BaseTTSService) pushToken(token string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.WriteString(token)
	var out []string
	for {
		cur := s.buf.String()
		idx := FindSentenceBoundary(cur)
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

var commonAbbreviations = []string{
	"mr.", "mrs.", "ms.", "dr.", "prof.", "sr.", "jr.", "st.", "vs.", "etc.", "e.g.", "i.e.",
}

// FindSentenceBoundary returns the byte index after the first sentence-ending punctuation
// in s, ignoring decimals ("3.14") and common English honorifics/abbreviations ("Dr. Smith").
func FindSentenceBoundary(s string) int {
	for i, r := range s {
		if r == '。' || r == '！' || r == '？' || r == '\n' {
			if i == 0 && r == '\n' {
				return 1
			}
			return i + len(string(r))
		}
		if r == '.' || r == '!' || r == '?' {
			nextIdx := i + 1
			if nextIdx >= len(s) {
				continue
			}
			nextByte := s[nextIdx]
			if r == '.' && i > 0 && unicode.IsDigit(rune(s[i-1])) && unicode.IsDigit(rune(nextByte)) {
				continue
			}
			if nextByte == ' ' || nextByte == '\n' || nextByte == '"' || nextByte == '\'' {
				if r == '.' && endsWithAbbreviation(s[:nextIdx]) {
					continue
				}
				return nextIdx
			}
		}
	}
	return -1
}

func endsWithAbbreviation(prefix string) bool {
	lower := strings.ToLower(strings.TrimSpace(prefix))
	for _, abbr := range commonAbbreviations {
		if lower == abbr || strings.HasSuffix(lower, " "+abbr) {
			return true
		}
	}
	return false
}

func (s *BaseTTSService) prepareText(sentence string) string {
	out := sentence
	if s.exprAdapter != nil {
		out = s.exprAdapter.Format(out)
	}
	if s.textTransform != nil {
		out = s.textTransform(out)
	}
	return strings.TrimSpace(out)
}

// EstimateWordTimestamps distributes words proportionally by rune count across totalDur.
func EstimateWordTimestamps(sentence string, totalDur time.Duration) []frames.TTSWordTimestamp {
	words := strings.Fields(sentence)
	if len(words) == 0 {
		return nil
	}
	totalRunes := 0
	for _, w := range words {
		totalRunes += max(1, len([]rune(w)))
	}
	var curRunes int
	out := make([]frames.TTSWordTimestamp, len(words))
	for i, w := range words {
		start := time.Duration(0)
		wLen := max(1, len([]rune(w)))
		end := totalDur
		if totalRunes > 0 && totalDur > 0 {
			start = totalDur * time.Duration(curRunes) / time.Duration(totalRunes)
			end = totalDur * time.Duration(curRunes+wLen) / time.Duration(totalRunes)
		}
		out[i] = frames.TTSWordTimestamp{Word: w, Start: start, End: end}
		curRunes += wLen
	}
	return out
}

func (s *BaseTTSService) synthesizeOne(turnCtx context.Context, rawSentence string) {
	sentence := s.prepareText(rawSentence)
	if sentence == "" {
		return
	}
	start := time.Now()
	gotFirst := false
	var chunks [][]byte
	var totalBytes int

	_ = s.PushFrame(turnCtx, frames.NewTTSStartedFrame(""), pipeline.Downstream)
	_ = s.PushFrame(turnCtx, frames.NewTTSTextFrame(rawSentence), pipeline.Downstream)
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
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		chunks = append(chunks, cp)
		totalBytes += len(cp)
		return nil
	})
	if err == nil && totalBytes > 0 {
		dur := time.Duration(totalBytes/2) * time.Second / time.Duration(s.sampleRate)
		if words := EstimateWordTimestamps(rawSentence, dur); len(words) > 0 {
			_ = s.PushFrame(turnCtx, frames.NewTTSWordTimestampsFrame("", words...), pipeline.Downstream)
		}
		for _, c := range chunks {
			if pErr := s.PushFrame(turnCtx, frames.NewTTSAudioRawFrame(c, s.sampleRate, 1), pipeline.Downstream); pErr != nil {
				break
			}
		}
	}
	_ = s.PushFrame(turnCtx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
	if err != nil && turnCtx.Err() == nil {
		_ = s.PushError(context.Background(), "tts synthesis failed", err, false)
	}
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

// Count returns the number of tracked words.
func (w *WordTimestampTracker) Count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.words)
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
