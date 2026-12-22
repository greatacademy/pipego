package expressive

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/classifiers"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// PerceptionSnapshot holds the most recently observed user paralinguistic state.
type PerceptionSnapshot struct {
	Tone       string
	VoiceCue   string
	Emotion    string
	Confidence float64
	UpdatedAt  time.Time
}

// PerceptionStore shares live user perception state between upstream readers
// (VoiceReader, ToneReader, PerceptionReader) and downstream ToneTagger / LLM instruction builders.
type PerceptionStore struct {
	mu   sync.RWMutex
	snap PerceptionSnapshot
}

// NewPerceptionStore creates an empty thread-safe PerceptionStore.
func NewPerceptionStore() *PerceptionStore {
	return &PerceptionStore{}
}

// Update merges non-empty perception fields into the store.
func (s *PerceptionStore) Update(f *frames.PerceptionFrame) {
	if f == nil {
		return
	}
	s.mu.Lock()
	if f.Tone != "" {
		s.snap.Tone = f.Tone
	}
	if f.VoiceCue != "" {
		s.snap.VoiceCue = f.VoiceCue
	}
	if f.Emotion != "" {
		s.snap.Emotion = f.Emotion
	}
	if f.Confidence > 0 {
		s.snap.Confidence = f.Confidence
	}
	s.snap.UpdatedAt = time.Now().UTC()
	s.mu.Unlock()
}

// Snapshot returns a copy of the latest PerceptionSnapshot.
func (s *PerceptionStore) Snapshot() PerceptionSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap
}

// PolicyLevel controls how frequently expressive cues (`<laugh>`, `<sigh>`, `<whisper>`, `<excited>`, `<calm>`) are emitted.
type PolicyLevel string

const (
	// PolicyConservative suppresses spontaneous sounds and allows only subtle calm/empathetic delivery tags.
	PolicyConservative PolicyLevel = "conservative"
	// PolicyBalanced permits natural delivery tags and occasional non-verbal sounds with turn cooldowns.
	PolicyBalanced PolicyLevel = "balanced"
	// PolicyExpressive permits rich delivery and sound cues on every turn where user emotion warrants it.
	PolicyExpressive PolicyLevel = "expressive"
)

// Policy governs which universal expressive tags are permitted and enforces per-turn tag caps and cooldowns.
type Policy struct {
	Level          PolicyLevel
	AllowedTags    []string
	MaxTagsPerTurn int
	CooldownTurns  int
}

// DefaultPolicy returns standard tag budgets for level.
func DefaultPolicy(level PolicyLevel) Policy {
	switch level {
	case PolicyConservative:
		return Policy{
			Level:          PolicyConservative,
			AllowedTags:    []string{"calm", "whisper"},
			MaxTagsPerTurn: 1,
			CooldownTurns:  2,
		}
	case PolicyExpressive:
		return Policy{
			Level:          PolicyExpressive,
			AllowedTags:    []string{"calm", "excited", "whisper", "sad", "laugh", "chuckle", "sigh", "gasp"},
			MaxTagsPerTurn: 3,
			CooldownTurns:  0,
		}
	case PolicyBalanced:
		return Policy{
			Level:          PolicyBalanced,
			AllowedTags:    []string{"calm", "excited", "whisper", "laugh", "sigh"},
			MaxTagsPerTurn: 2,
			CooldownTurns:  1,
		}
	default:
		return Policy{
			Level:          PolicyBalanced,
			AllowedTags:    []string{"calm", "excited", "whisper", "laugh", "sigh"},
			MaxTagsPerTurn: 2,
			CooldownTurns:  1,
		}
	}
}

// BuildInstructions generates system prompt instructions teaching an LLM how to emit
// universal `<tag>` markup constrained by policy and informed by snap.
func BuildInstructions(policy Policy, snap PerceptionSnapshot) string {
	if len(policy.AllowedTags) == 0 {
		policy = DefaultPolicy(policy.Level)
	}
	tags := make([]string, len(policy.AllowedTags))
	for i, t := range policy.AllowedTags {
		tags[i] = "<" + t + ">"
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "You may prefix phrases with at most %d expressive voice tags from [%s] when natural.",
		max(1, policy.MaxTagsPerTurn), strings.Join(tags, ", "))
	if snap.Tone != "" || snap.VoiceCue != "" {
		fmt.Fprintf(&sb, " User perception cues: tone=%q, voice=%q.", snap.Tone, snap.VoiceCue)
	}
	return sb.String()
}

// NewPerceptionReader observes PerceptionFrames flowing down the pipeline and updates store.
func NewPerceptionReader(store *PerceptionStore) pipeline.Processor {
	return pipeline.FuncProcessor("PerceptionReader", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if pf, ok := f.(*frames.PerceptionFrame); ok && dir == pipeline.Downstream && store != nil {
			store.Update(pf)
		}
		return bp.PushFrame(ctx, f, dir)
	})
}

// NewVoiceReader creates a pipeline Processor that analyzes UserStoppedSpeaking audio segments
// with VoiceClassifier, updates store, and emits PerceptionFrames.
func NewVoiceReader(store *PerceptionStore) pipeline.Processor {
	vc := classifiers.NewVoiceClassifier()
	var mu sync.Mutex
	var pcmBuf []byte
	sr := 16000

	return pipeline.FuncProcessor("VoiceReader", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.InputAudioRawFrame:
				mu.Lock()
				if v.SampleRate > 0 {
					sr = v.SampleRate
				}
				pcmBuf = append(pcmBuf, v.Audio...)
				maxB := sr * 2 * 4
				if len(pcmBuf) > maxB {
					pcmBuf = append([]byte(nil), pcmBuf[len(pcmBuf)-maxB:]...)
				}
				mu.Unlock()
			case *frames.UserStoppedSpeakingFrame:
				mu.Lock()
				audioCopy := append([]byte(nil), pcmBuf...)
				pcmBuf = pcmBuf[:0]
				curSR := sr
				mu.Unlock()
				if len(audioCopy) > 0 {
					if dec, err := vc.Classify(ctx, classifiers.Input{AudioPCM16: audioCopy, SampleRate: curSR}); err == nil {
						pf := frames.NewPerceptionFrame("", dec.VoiceCue, dec.Label, dec.Confidence)
						if store != nil {
							store.Update(pf)
						}
						_ = bp.PushFrame(ctx, pf, pipeline.Downstream)
					}
				}
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})
}

// NewToneReader creates a pipeline Processor that classifies finalized TranscriptionFrames
// with ToneClassifier, updates store, and emits PerceptionFrames.
func NewToneReader(store *PerceptionStore) pipeline.Processor {
	tc := classifiers.NewToneClassifier()
	return pipeline.FuncProcessor("ToneReader", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if err := bp.PushFrame(ctx, f, dir); err != nil {
			return err
		}
		if tf, ok := f.(*frames.TranscriptionFrame); ok && dir == pipeline.Downstream && strings.TrimSpace(tf.Text) != "" {
			if dec, err := tc.Classify(ctx, classifiers.Input{Text: tf.Text}); err == nil {
				pf := frames.NewPerceptionFrame(dec.Tone, "", dec.Label, dec.Confidence)
				if store != nil {
					store.Update(pf)
				}
				return bp.PushFrame(ctx, pf, pipeline.Downstream)
			}
		}
		return nil
	})
}

// ToneTaggerProcessor enforces an expressive Policy on streamed LLMTextFrames,
// automatically prepending empathetic delivery tags based on PerceptionStore when
// untagged, stripping disallowed/excess tags, and optionally formatting into provider markup.
type ToneTaggerProcessor struct {
	*pipeline.BaseProcessor
	policy  Policy
	store   *PerceptionStore
	adapter *llm.ExpressionAdapter

	mu             sync.Mutex
	tagsThisTurn   int
	cooldownRemain int
	turnTagged     bool
}

// NewToneTaggerProcessor creates a ToneTaggerProcessor bound to policy, store, and optional provider adapter.
func NewToneTaggerProcessor(policy Policy, store *PerceptionStore, adapter *llm.ExpressionAdapter) *ToneTaggerProcessor {
	if len(policy.AllowedTags) == 0 {
		policy = DefaultPolicy(policy.Level)
	}
	tp := &ToneTaggerProcessor{
		policy:  policy,
		store:   store,
		adapter: adapter,
	}
	tp.BaseProcessor = pipeline.NewBaseProcessor("ToneTaggerProcessor", tp.handleFrame)
	return tp
}

func (tp *ToneTaggerProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return tp.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.LLMFullResponseStartFrame:
		tp.mu.Lock()
		tp.tagsThisTurn = 0
		tp.turnTagged = false
		tp.mu.Unlock()
		return tp.PushFrame(ctx, frame, dir)

	case *frames.LLMFullResponseEndFrame:
		tp.mu.Lock()
		if tp.tagsThisTurn > 0 {
			tp.cooldownRemain = tp.policy.CooldownTurns
		} else if tp.cooldownRemain > 0 {
			tp.cooldownRemain--
		}
		tp.mu.Unlock()
		return tp.PushFrame(ctx, frame, dir)

	case *frames.LLMTextFrame:
		if f.SkipTTS || strings.TrimSpace(f.Text) == "" {
			return tp.PushFrame(ctx, frame, dir)
		}
		rewritten := tp.processTextChunk(f.Text)
		outFrame := frames.NewLLMTextFrame(rewritten)
		return tp.PushFrame(ctx, outFrame, dir)

	default:
		return tp.PushFrame(ctx, frame, dir)
	}
}

func (tp *ToneTaggerProcessor) processTextChunk(text string) string {
	tp.mu.Lock()
	defer tp.mu.Unlock()

	if tp.cooldownRemain > 0 {
		return llm.NewBaseExpressionAdapter().Format(text)
	}

	if !tp.turnTagged && !strings.Contains(text, "<") && tp.store != nil && tp.tagsThisTurn < tp.policy.MaxTagsPerTurn {
		snap := tp.store.Snapshot()
		inferred := inferTagForPerception(snap, tp.policy.AllowedTags)
		if inferred != "" {
			text = "<" + inferred + "> " + text
			tp.tagsThisTurn++
			tp.turnTagged = true
		}
	}

	var out strings.Builder
	rem := text
	for {
		lt := strings.IndexByte(rem, '<')
		if lt < 0 {
			out.WriteString(rem)
			break
		}
		gt := strings.IndexByte(rem[lt:], '>')
		if gt < 0 {
			out.WriteString(rem)
			break
		}
		out.WriteString(rem[:lt])
		tag := strings.ToLower(strings.TrimSpace(rem[lt+1 : lt+gt]))
		if slices.Contains(tp.policy.AllowedTags, tag) && (tp.turnTagged || tp.tagsThisTurn < tp.policy.MaxTagsPerTurn) {
			if !tp.turnTagged {
				tp.tagsThisTurn++
			}
			tp.turnTagged = true
			out.WriteString("<" + tag + ">")
		}
		rem = rem[lt+gt+1:]
	}

	result := out.String()
	if tp.adapter != nil {
		result = tp.adapter.Format(result)
	}
	return result
}

func inferTagForPerception(snap PerceptionSnapshot, allowed []string) string {
	var candidate string
	switch {
	case snap.VoiceCue == "whisper":
		candidate = "whisper"
	case snap.Tone == "frustrated" || snap.Tone == "urgent":
		candidate = "calm"
	case snap.Tone == "excited" || snap.VoiceCue == "energetic":
		candidate = "excited"
	}
	if candidate != "" && slices.Contains(allowed, candidate) {
		return candidate
	}
	return ""
}
