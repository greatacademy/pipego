package eval

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// SuiteReport aggregates outcomes from running multiple scenarios concurrently.
type SuiteReport struct {
	Passed  int       `json:"passed"`
	Failed  int       `json:"failed"`
	Total   int       `json:"total"`
	Reports []*Report `json:"reports"`
}

// RunSuite runs scenarios concurrently (up to maxConcurrency) using buildPipeline
// to instantiate a fresh processor pipeline for each scenario.
func RunSuite(
	ctx context.Context,
	scenarios []Scenario,
	maxConcurrency int,
	buildPipeline func(Scenario) []pipeline.Processor,
	opts ...RunOption,
) (*SuiteReport, error) {
	if maxConcurrency <= 0 {
		maxConcurrency = 4
	}
	reports := make([]*Report, len(scenarios))
	errs := make([]error, len(scenarios))
	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup

	for i, sc := range scenarios {
		wg.Add(1)
		go func(idx int, scenario Scenario) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			reports[idx], errs[idx] = RunScenarioWithOptions(ctx, scenario, buildPipeline(scenario), opts...)
		}(i, sc)
	}
	wg.Wait()

	sr := &SuiteReport{
		Total:   len(scenarios),
		Reports: reports,
	}
	for i, err := range errs {
		if err != nil {
			return sr, err
		}
		if reports[i] != nil && reports[i].Passed {
			sr.Passed++
		} else {
			sr.Failed++
		}
	}
	return sr, nil
}

// ConversationEntry records a single user or assistant turn for offline replay/judging.
type ConversationEntry struct {
	Role      string    `json:"role"`
	Text      string    `json:"text"`
	Timestamp time.Time `json:"timestamp"`
}

// ConversationRecorder is a pipeline.Observer that captures finalized user
// transcriptions and assistant responses into a JSON-serializable transcript.
type ConversationRecorder struct {
	mu      sync.Mutex
	seen    map[uint64]struct{}
	botBuf  strings.Builder
	entries []ConversationEntry
}

// NewConversationRecorder creates a ConversationRecorder observer.
func NewConversationRecorder() *ConversationRecorder {
	return &ConversationRecorder{seen: make(map[uint64]struct{})}
}

// OnProcessFrame ignores process events (records on push).
func (*ConversationRecorder) OnProcessFrame(pipeline.FrameEvent) {}

// OnPushFrame records finalized transcriptions and LLM responses.
func (r *ConversationRecorder) OnPushFrame(ev pipeline.FrameEvent) {
	if ev.Frame == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.seen[ev.Frame.ID()]; dup {
		return
	}
	r.seen[ev.Frame.ID()] = struct{}{}

	switch f := ev.Frame.(type) {
	case *frames.TranscriptionFrame:
		if txt := strings.TrimSpace(f.Text); txt != "" {
			r.entries = append(r.entries, ConversationEntry{
				Role:      "user",
				Text:      txt,
				Timestamp: time.Now().UTC(),
			})
		}
	case *frames.LLMFullResponseStartFrame:
		r.botBuf.Reset()
	case *frames.LLMTextFrame:
		r.botBuf.WriteString(f.Text)
	case *frames.LLMFullResponseEndFrame:
		if txt := strings.TrimSpace(r.botBuf.String()); txt != "" {
			r.entries = append(r.entries, ConversationEntry{
				Role:      "assistant",
				Text:      txt,
				Timestamp: time.Now().UTC(),
			})
		}
		r.botBuf.Reset()
	}
}

// Entries returns a copy of the recorded conversation transcript.
func (r *ConversationRecorder) Entries() []ConversationEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ConversationEntry, len(r.entries))
	copy(out, r.entries)
	return out
}

// WriteJSON encodes the recorded conversation transcript as JSON to w.
func (r *ConversationRecorder) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r.Entries())
}
