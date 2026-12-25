package turns

import (
	"context"
	"sync"
	"time"
	"unicode"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// MuteStrategy decides whether incoming user speech/audio should be muted given
// the current conversation state.
type MuteStrategy interface {
	ShouldMute(frame frames.Frame) bool
}

// MuteUntilFirstBotCompleteStrategy mutes user input until the bot finishes its
// first spoken utterance (preventing early greeting barge-in).
type MuteUntilFirstBotCompleteStrategy struct {
	mu              sync.Mutex
	botHasCompleted bool
}

// NewMuteUntilFirstBotCompleteStrategy creates a MuteUntilFirstBotCompleteStrategy.
func NewMuteUntilFirstBotCompleteStrategy() *MuteUntilFirstBotCompleteStrategy {
	return &MuteUntilFirstBotCompleteStrategy{}
}

// ShouldMute tracks BotStoppedSpeakingFrame and returns true until it has been observed.
func (s *MuteUntilFirstBotCompleteStrategy) ShouldMute(frame frames.Frame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := frame.(*frames.BotStoppedSpeakingFrame); ok {
		s.botHasCompleted = true
		return false
	}
	return !s.botHasCompleted
}

// FunctionCallMuteStrategy mutes user input while an LLM tool call is in flight.
type FunctionCallMuteStrategy struct {
	mu       sync.Mutex
	inFlight int
}

// NewFunctionCallMuteStrategy creates a FunctionCallMuteStrategy.
func NewFunctionCallMuteStrategy() *FunctionCallMuteStrategy {
	return &FunctionCallMuteStrategy{}
}

// ShouldMute tracks FunctionCallInProgressFrame / FunctionCallResultFrame balance.
func (s *FunctionCallMuteStrategy) ShouldMute(frame frames.Frame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch frame.(type) {
	case *frames.FunctionCallInProgressFrame:
		s.inFlight++
	case *frames.FunctionCallResultFrame:
		if s.inFlight > 0 {
			s.inFlight--
		}
	}
	return s.inFlight > 0
}

// CountWords counts words in text with CJK awareness: each CJK ideograph or
// kana/hangul/bopomofo character counts as one word, contiguous runs of other
// letters/digits (allowing internal apostrophes such as "don't") count as one
// word, and punctuation/whitespace are ignored.
func CountWords(text string) int {
	runes := []rune(text)
	words := 0
	inWord := false
	for i, r := range runes {
		if isCJKWordRune(r) {
			if inWord {
				words++
				inWord = false
			}
			words++
			continue
		}
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			inWord = true
			continue
		}
		if (r == '\'' || r == '’') && inWord && i+1 < len(runes) {
			next := runes[i+1]
			if !isCJKWordRune(next) && (unicode.IsLetter(next) || unicode.IsNumber(next)) {
				continue
			}
		}
		if inWord {
			words++
			inWord = false
		}
	}
	if inWord {
		words++
	}
	return words
}

func isCJKWordRune(r rune) bool {
	return unicode.Is(unicode.Han, r) ||
		unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) ||
		unicode.Is(unicode.Hangul, r) ||
		unicode.Is(unicode.Bopomofo, r)
}

// MinWordsStartStrategy gates turn-start transcriptions until at least MinWords words appear.
// If WordCounter is nil, the CJK-aware CountWords function is used.
type MinWordsStartStrategy struct {
	MinWords    int
	WordCounter func(string) int
}

// Matches reports whether text contains at least MinWords words.
func (s MinWordsStartStrategy) Matches(text string) bool {
	n := s.MinWords
	if n <= 0 {
		n = 1
	}
	counter := s.WordCounter
	if counter == nil {
		counter = CountWords
	}
	return counter(text) >= n
}

// UserIdleController watches for periods where neither user nor bot is speaking
// and invokes onIdle with an incrementing retry counter.
type UserIdleController struct {
	*pipeline.BaseProcessor

	timeout time.Duration
	onIdle  func(ctx context.Context, retryCount int) (continueWatching bool, err error)

	mu       sync.Mutex
	resetCh  chan struct{}
	cancel   context.CancelFunc
	speaking bool
}

// NewUserIdleController creates a UserIdleController with the given timeout and callback.
func NewUserIdleController(timeout time.Duration, onIdle func(ctx context.Context, retryCount int) (bool, error)) *UserIdleController {
	c := &UserIdleController{
		timeout: timeout,
		onIdle:  onIdle,
		resetCh: make(chan struct{}, 1),
	}
	c.BaseProcessor = pipeline.NewBaseProcessor("UserIdleController", c.handleFrame)
	return c
}

// Start launches the idle monitor alongside the processor loop.
func (c *UserIdleController) Start(ctx context.Context) error {
	if err := c.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	wctx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()
	c.Go(func() { c.watch(wctx) })
	return nil
}

// Stop stops the idle monitor and processor loop.
func (c *UserIdleController) Stop(ctx context.Context) error {
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return c.BaseProcessor.Stop(ctx)
}

func (c *UserIdleController) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	switch frame.(type) {
	case *frames.UserStartedSpeakingFrame, *frames.BotStartedSpeakingFrame:
		c.mu.Lock()
		c.speaking = true
		c.mu.Unlock()
		c.resetTimer()
	case *frames.UserStoppedSpeakingFrame, *frames.BotStoppedSpeakingFrame, *frames.TranscriptionFrame:
		c.mu.Lock()
		c.speaking = false
		c.mu.Unlock()
		c.resetTimer()
	}
	return c.PushFrame(ctx, frame, dir)
}

func (c *UserIdleController) resetTimer() {
	select {
	case c.resetCh <- struct{}{}:
	default:
	}
}

func (c *UserIdleController) watch(ctx context.Context) {
	if c.timeout <= 0 {
		return
	}
	timer := time.NewTimer(c.timeout)
	defer timer.Stop()
	retry := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.resetCh:
			retry = 0
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(c.timeout)
		case <-timer.C:
			c.mu.Lock()
			busy := c.speaking
			c.mu.Unlock()
			if busy {
				timer.Reset(c.timeout)
				continue
			}
			retry++
			if c.onIdle != nil {
				cont, err := c.onIdle(ctx, retry)
				if err != nil || !cont {
					return
				}
			}
			timer.Reset(c.timeout)
		}
	}
}
