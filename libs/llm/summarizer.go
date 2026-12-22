package llm

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SummarizeFunc generates a concise textual summary of older conversation turns.
type SummarizeFunc func(ctx context.Context, messages []Message) (string, error)

// TokenEstimator estimates the token count of a single Message.
type TokenEstimator func(msg Message) int

// DefaultTokenEstimator approximates token count at ~4 characters per token
// (plus a small per-message framing overhead).
func DefaultTokenEstimator(msg Message) int {
	chars := len(msg.Content)
	for _, p := range msg.Parts {
		chars += len(p.Text)
		if p.URL != "" || p.Data != "" {
			chars += 340 // rough image token overhead (~85 tokens)
		}
	}
	for _, tc := range msg.ToolCalls {
		chars += len(tc.Name) + 16
	}
	return (chars+3)/4 + 4
}

// SummarizerConfig configures a ContextSummarizer pipeline processor.
type SummarizerConfig struct {
	// MaxUnsummarizedMessages triggers compaction once non-system messages exceed
	// this threshold (default 20).
	MaxUnsummarizedMessages int
	// MaxContextTokens optionally triggers compaction once total estimated tokens
	// across the context exceed this budget (0 disables token-based triggering).
	MaxContextTokens int
	// MinMessagesToKeep preserves at least this many most-recent messages verbatim
	// after summarization (default 4).
	MinMessagesToKeep int
	// SummaryPrefix prepends the generated summary inside the injected system message
	// (default "Summary of earlier conversation: ").
	SummaryPrefix string
	// Summarize generates the summary string from older messages (required).
	Summarize SummarizeFunc
	// EstimateTokens overrides token counting (defaults to DefaultTokenEstimator).
	EstimateTokens TokenEstimator
	// OnSummarized is optionally called after each successful compaction.
	OnSummarized func(compressedCount int, summary string)
}

// SummarizerStats reports cumulative context compaction counters.
type SummarizerStats struct {
	SummariesRun       int64
	MessagesCompressed int64
}

// ContextSummarizer is a pipeline processor placed ahead of an LLMService that
// monitors incoming ContextFrames and automatically compresses older turns into
// a concise summary when message-count or token budgets are exceeded while
// preserving leading system instructions, tool-call/result pairs, and recent turns.
type ContextSummarizer struct {
	*pipeline.BaseProcessor
	cfg SummarizerConfig

	summariesRun       atomic.Int64
	messagesCompressed atomic.Int64
}

// NewContextSummarizer creates a ContextSummarizer processor.
func NewContextSummarizer(cfg SummarizerConfig) *ContextSummarizer {
	if cfg.MaxUnsummarizedMessages <= 0 {
		cfg.MaxUnsummarizedMessages = 20
	}
	if cfg.MinMessagesToKeep <= 0 {
		cfg.MinMessagesToKeep = 4
	}
	if cfg.SummaryPrefix == "" {
		cfg.SummaryPrefix = "Summary of earlier conversation: "
	}
	if cfg.EstimateTokens == nil {
		cfg.EstimateTokens = DefaultTokenEstimator
	}
	s := &ContextSummarizer{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("ContextSummarizer", s.handleFrame)
	return s
}

// Stats returns cumulative summarization statistics.
func (s *ContextSummarizer) Stats() SummarizerStats {
	return SummarizerStats{
		SummariesRun:       s.summariesRun.Load(),
		MessagesCompressed: s.messagesCompressed.Load(),
	}
}

func (s *ContextSummarizer) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		if cf, ok := frame.(*ContextFrame); ok && cf.Context != nil {
			if _, err := s.MaybeSummarize(ctx, cf.Context); err != nil {
				_ = s.PushError(ctx, "context summarization failed", err, false)
			}
		}
	}
	return s.PushFrame(ctx, frame, dir)
}

// MaybeSummarize compacts lctx if either the message-count or token threshold
// is exceeded. Returns true if summarization ran.
func (s *ContextSummarizer) MaybeSummarize(ctx context.Context, lctx *Context) (bool, error) {
	if lctx == nil || s.cfg.Summarize == nil {
		return false, nil
	}
	msgs := lctx.Messages()
	if !s.shouldSummarize(msgs) {
		return false, nil
	}
	return s.compact(ctx, lctx, msgs)
}

// ForceSummarize compacts lctx immediately if there are older messages beyond
// MinMessagesToKeep, regardless of configured thresholds.
func (s *ContextSummarizer) ForceSummarize(ctx context.Context, lctx *Context) (bool, error) {
	if lctx == nil || s.cfg.Summarize == nil {
		return false, nil
	}
	return s.compact(ctx, lctx, lctx.Messages())
}

func (s *ContextSummarizer) shouldSummarize(msgs []Message) bool {
	nonSystem := 0
	totalTokens := 0
	for i, m := range msgs {
		totalTokens += s.cfg.EstimateTokens(m)
		if i == 0 && m.Role == RoleSystem {
			continue
		}
		nonSystem++
	}
	if nonSystem > s.cfg.MaxUnsummarizedMessages {
		return true
	}
	if s.cfg.MaxContextTokens > 0 && totalTokens > s.cfg.MaxContextTokens {
		return true
	}
	return false
}

func (s *ContextSummarizer) compact(ctx context.Context, lctx *Context, snapshot []Message) (bool, error) {
	startIdx := 0
	var leading []Message
	if len(snapshot) > 0 && snapshot[0].Role == RoleSystem && !strings.HasPrefix(snapshot[0].Content, s.cfg.SummaryPrefix) {
		leading = append(leading, snapshot[0])
		startIdx = 1
	}

	if len(snapshot)-startIdx <= s.cfg.MinMessagesToKeep {
		return false, nil
	}
	cutIdx := len(snapshot) - s.cfg.MinMessagesToKeep

	// Never split an assistant tool-call turn from its matching tool results:
	// back cutIdx up past any leading RoleTool messages in the kept tail.
	for cutIdx > startIdx && snapshot[cutIdx].Role == RoleTool {
		cutIdx--
	}
	// If the message right at cutIdx is an assistant message with ToolCalls, keep it
	// together with its RoleTool results in the kept tail (already true since we backed up
	// over RoleTool messages, or if cutIdx landed on the assistant call itself).
	if cutIdx <= startIdx {
		return false, nil
	}

	toSummarize := snapshot[startIdx:cutIdx]
	summary, err := s.cfg.Summarize(ctx, toSummarize)
	if err != nil {
		return false, err
	}
	summary = strings.TrimSpace(summary)
	if summary == "" {
		return false, nil
	}

	next := make([]Message, 0, len(leading)+1+len(snapshot[cutIdx:]))
	next = append(next, leading...)
	next = append(next, Message{
		Role:    RoleSystem,
		Content: s.cfg.SummaryPrefix + summary,
	})
	next = append(next, snapshot[cutIdx:]...)
	lctx.ReplaceMessages(next)

	s.summariesRun.Add(1)
	s.messagesCompressed.Add(int64(len(toSummarize)))
	if s.cfg.OnSummarized != nil {
		s.cfg.OnSummarized(len(toSummarize), summary)
	}
	return true, nil
}
