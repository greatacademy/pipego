package pipeline

import (
	"context"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
)

// GatedAggregator buffers downstream frames matching gateMatch while the gate is
// closed, and flushes them in FIFO order as soon as a frame matching openMatch
// arrives (or Open is called).
type GatedAggregator struct {
	*BaseProcessor
	gateMatch func(frames.Frame) bool
	openMatch func(frames.Frame) bool

	mu     sync.Mutex
	open   bool
	queued []frames.Frame
}

// NewGatedAggregator creates a GatedAggregator starting in the closed state.
func NewGatedAggregator(gateMatch, openMatch func(frames.Frame) bool) *GatedAggregator {
	ga := &GatedAggregator{
		gateMatch: gateMatch,
		openMatch: openMatch,
	}
	ga.BaseProcessor = NewBaseProcessor("GatedAggregator", ga.handleFrame)
	return ga
}

// Close closes the gate so matching frames are buffered.
func (ga *GatedAggregator) Close() {
	ga.mu.Lock()
	ga.open = false
	ga.mu.Unlock()
}

// Open opens the gate and flushes any buffered frames downstream.
func (ga *GatedAggregator) Open(ctx context.Context) error {
	ga.mu.Lock()
	ga.open = true
	pending := append([]frames.Frame(nil), ga.queued...)
	ga.queued = ga.queued[:0]
	ga.mu.Unlock()

	for _, f := range pending {
		if err := ga.PushFrame(ctx, f, Downstream); err != nil {
			return err
		}
	}
	return nil
}

func (ga *GatedAggregator) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return ga.PushFrame(ctx, frame, dir)
	}
	if _, ok := frame.(*frames.InterruptionFrame); ok {
		ga.mu.Lock()
		ga.queued = ga.queued[:0]
		ga.mu.Unlock()
		return ga.PushFrame(ctx, frame, dir)
	}
	if ga.openMatch != nil && ga.openMatch(frame) {
		if err := ga.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		return ga.Open(ctx)
	}
	if ga.gateMatch != nil && ga.gateMatch(frame) {
		ga.mu.Lock()
		if !ga.open {
			ga.queued = append(ga.queued, frame)
			ga.mu.Unlock()
			return nil
		}
		ga.mu.Unlock()
	}
	return ga.PushFrame(ctx, frame, dir)
}

// VoicemailClassification represents the detected call answering party.
type VoicemailClassification string

const (
	// ClassificationUnknown indicates not enough text has been observed yet.
	ClassificationUnknown VoicemailClassification = "unknown"
	// ClassificationHuman indicates a live human answered the call.
	ClassificationHuman VoicemailClassification = "human"
	// ClassificationVoicemail indicates an automated voicemail greeting answered.
	ClassificationVoicemail VoicemailClassification = "voicemail"
)

// VoicemailDetector inspects inbound TranscriptionFrames to classify whether a
// call was answered by a human or voicemail, invoking onClassified once decided.
type VoicemailDetector struct {
	*BaseProcessor
	classifier   func(text string) VoicemailClassification
	onClassified func(ctx context.Context, c VoicemailClassification, text string)

	mu         sync.Mutex
	classified VoicemailClassification
}

// DefaultVoicemailClassifier applies standard greeting phrase heuristics.
func DefaultVoicemailClassifier(text string) VoicemailClassification {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return ClassificationUnknown
	}
	voicemailCues := []string{
		"leave a message",
		"after the tone",
		"at the tone",
		"after the beep",
		"voicemail",
		"not available",
		"unavailable to take your call",
		"please record your message",
	}
	for _, cue := range voicemailCues {
		if strings.Contains(lower, cue) {
			return ClassificationVoicemail
		}
	}
	return ClassificationHuman
}

// NewVoicemailDetector creates a VoicemailDetector processor.
func NewVoicemailDetector(
	classifier func(string) VoicemailClassification,
	onClassified func(context.Context, VoicemailClassification, string),
) *VoicemailDetector {
	if classifier == nil {
		classifier = DefaultVoicemailClassifier
	}
	vd := &VoicemailDetector{
		classifier:   classifier,
		onClassified: onClassified,
		classified:   ClassificationUnknown,
	}
	vd.BaseProcessor = NewBaseProcessor("VoicemailDetector", vd.handleFrame)
	return vd
}

// Classification returns the latest determined classification.
func (vd *VoicemailDetector) Classification() VoicemailClassification {
	vd.mu.Lock()
	defer vd.mu.Unlock()
	return vd.classified
}

func (vd *VoicemailDetector) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir == Downstream {
		if tf, ok := frame.(*frames.TranscriptionFrame); ok {
			vd.mu.Lock()
			already := vd.classified != ClassificationUnknown
			vd.mu.Unlock()
			if !already {
				c := vd.classifier(tf.Text)
				if c != ClassificationUnknown {
					vd.mu.Lock()
					vd.classified = c
					vd.mu.Unlock()
					if vd.onClassified != nil {
						vd.onClassified(ctx, c, tf.Text)
					}
				}
			}
		}
	}
	return vd.PushFrame(ctx, frame, dir)
}

// SyncParallelPipeline executes multiple branch processors synchronously on each
// incoming frame and waits for all branches to finish processing that frame before
// advancing to the next frame.
type SyncParallelPipeline struct {
	*BaseProcessor
	branches []func(ctx context.Context, f frames.Frame) ([]frames.Frame, error)
}

// NewSyncParallelPipeline creates a SyncParallelPipeline from pure per-frame branch functions.
func NewSyncParallelPipeline(branches ...func(ctx context.Context, f frames.Frame) ([]frames.Frame, error)) *SyncParallelPipeline {
	sp := &SyncParallelPipeline{branches: branches}
	sp.BaseProcessor = NewBaseProcessor("SyncParallelPipeline", sp.handleFrame)
	return sp
}

func (sp *SyncParallelPipeline) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return sp.PushFrame(ctx, frame, dir)
	}
	switch frame.(type) {
	case *frames.StartFrame, *frames.EndFrame, *frames.CancelFrame, *frames.InterruptionFrame:
		return sp.PushFrame(ctx, frame, dir)
	}

	results := make([][]frames.Frame, len(sp.branches))
	errs := make([]error, len(sp.branches))
	var wg sync.WaitGroup
	for i, fn := range sp.branches {
		wg.Add(1)
		go func(idx int, branch func(context.Context, frames.Frame) ([]frames.Frame, error)) {
			defer wg.Done()
			results[idx], errs[idx] = branch(ctx, frame)
		}(i, fn)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	seen := make(map[uint64]struct{})
	for _, out := range results {
		for _, f := range out {
			if f == nil {
				continue
			}
			if _, dup := seen[f.ID()]; dup {
				continue
			}
			seen[f.ID()] = struct{}{}
			if err := sp.PushFrame(ctx, f, Downstream); err != nil {
				return err
			}
		}
	}
	return nil
}

// FrameSequencer delays non-anchor frames that arrive while an anchor frame is in
// flight, releasing them strictly after the anchor's completion frame arrives.
type FrameSequencer struct {
	*BaseProcessor
	isAnchorStart func(frames.Frame) bool
	isAnchorEnd   func(frames.Frame) bool

	mu       sync.Mutex
	inAnchor bool
	deferred []frames.Frame
}

// NewFrameSequencer creates a FrameSequencer processor.
func NewFrameSequencer(isAnchorStart, isAnchorEnd func(frames.Frame) bool) *FrameSequencer {
	fs := &FrameSequencer{
		isAnchorStart: isAnchorStart,
		isAnchorEnd:   isAnchorEnd,
	}
	fs.BaseProcessor = NewBaseProcessor("FrameSequencer", fs.handleFrame)
	return fs
}

func (fs *FrameSequencer) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return fs.PushFrame(ctx, frame, dir)
	}
	if _, ok := frame.(*frames.InterruptionFrame); ok {
		fs.mu.Lock()
		fs.inAnchor = false
		fs.deferred = fs.deferred[:0]
		fs.mu.Unlock()
		return fs.PushFrame(ctx, frame, dir)
	}
	if fs.isAnchorStart != nil && fs.isAnchorStart(frame) {
		fs.mu.Lock()
		fs.inAnchor = true
		fs.mu.Unlock()
		return fs.PushFrame(ctx, frame, dir)
	}
	if fs.isAnchorEnd != nil && fs.isAnchorEnd(frame) {
		if err := fs.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		fs.mu.Lock()
		fs.inAnchor = false
		pending := append([]frames.Frame(nil), fs.deferred...)
		fs.deferred = fs.deferred[:0]
		fs.mu.Unlock()
		for _, f := range pending {
			if err := fs.PushFrame(ctx, f, Downstream); err != nil {
				return err
			}
		}
		return nil
	}
	if _, isSys := frame.(frames.SystemFrame); !isSys {
		fs.mu.Lock()
		if fs.inAnchor {
			fs.deferred = append(fs.deferred, frame)
			fs.mu.Unlock()
			return nil
		}
		fs.mu.Unlock()
	}
	return fs.PushFrame(ctx, frame, dir)
}
