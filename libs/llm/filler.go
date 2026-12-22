package llm

import (
	"context"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// FillerConfig configures a dwell-aware FillerScheduler during long-running tool calls
// (inspired by LiveKit Agents' voice/filler_scheduler.py).
type FillerConfig struct {
	// Delay is the idle dwell duration required before emitting the first filler speech.
	Delay time.Duration
	// Interval is the repeat interval between subsequent fillers (zero disables repeats).
	Interval time.Duration
	// MaxSteps caps total filler utterances emitted for a single in-flight tool call (default 1).
	MaxSteps int
	// Source generates the filler phrase for step (0-indexed). Return "" to skip.
	Source func(step int) string
}

// FillerScheduler emits polite filler TTSSpeakFrames while one or more tool calls
// are in flight, waiting until both user and bot are idle for Delay and resetting
// the dwell window whenever either party speaks or ResetDwell is called.
type FillerScheduler struct {
	*pipeline.BaseProcessor
	cfg FillerConfig

	mu           sync.Mutex
	inFlight     map[string]struct{}
	userSpeaking bool
	botSpeaking  bool
	stepsEmitted int
	dwellTimer   *time.Timer
}

// NewFillerScheduler creates a dwell-aware FillerScheduler processor.
func NewFillerScheduler(cfg FillerConfig) *FillerScheduler {
	if cfg.Delay <= 0 {
		cfg.Delay = 1500 * time.Millisecond
	}
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = 1
	}
	if cfg.Source == nil {
		cfg.Source = func(_ int) string { return "One moment while I check that for you." }
	}
	fs := &FillerScheduler{
		cfg:      cfg,
		inFlight: make(map[string]struct{}),
	}
	fs.BaseProcessor = pipeline.NewBaseProcessor("FillerScheduler", fs.handleFrame)
	return fs
}

// Stop cancels any active dwell timer and stops the underlying processor.
func (fs *FillerScheduler) Stop(ctx context.Context) error {
	fs.mu.Lock()
	clear(fs.inFlight)
	fs.stopTimerLocked()
	fs.stepsEmitted = 0
	fs.mu.Unlock()
	return fs.BaseProcessor.Stop(ctx)
}

// ResetDwell aborts the current idle dwell timer and restarts it once idle,
// allowing long-running tools to signal active progress without colliding with fillers.
func (fs *FillerScheduler) ResetDwell() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.rescheduleLocked(fs.cfg.Delay)
}

func (fs *FillerScheduler) stopTimerLocked() {
	if fs.dwellTimer != nil {
		fs.dwellTimer.Stop()
		fs.dwellTimer = nil
	}
}

func (fs *FillerScheduler) rescheduleLocked(after time.Duration) {
	fs.stopTimerLocked()
	if len(fs.inFlight) == 0 || fs.userSpeaking || fs.botSpeaking || fs.stepsEmitted >= fs.cfg.MaxSteps {
		return
	}
	fs.dwellTimer = time.AfterFunc(after, fs.fireFiller)
}

func (fs *FillerScheduler) fireFiller() {
	fs.mu.Lock()
	if len(fs.inFlight) == 0 || fs.userSpeaking || fs.botSpeaking || fs.stepsEmitted >= fs.cfg.MaxSteps {
		fs.dwellTimer = nil
		fs.mu.Unlock()
		return
	}
	step := fs.stepsEmitted
	fs.stepsEmitted++
	text := fs.cfg.Source(step)
	if fs.cfg.Interval > 0 && fs.stepsEmitted < fs.cfg.MaxSteps {
		fs.dwellTimer = time.AfterFunc(fs.cfg.Interval, fs.fireFiller)
	} else {
		fs.dwellTimer = nil
	}
	fs.mu.Unlock()

	if text != "" {
		_ = fs.PushFrame(context.Background(), frames.NewTTSSpeakFrame(text), pipeline.Downstream)
	}
}

func (fs *FillerScheduler) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		fs.mu.Lock()
		switch f := frame.(type) {
		case *frames.UserStartedSpeakingFrame:
			fs.userSpeaking = true
			fs.stopTimerLocked()
		case *frames.UserStoppedSpeakingFrame:
			fs.userSpeaking = false
			fs.rescheduleLocked(fs.cfg.Delay)
		case *frames.BotStartedSpeakingFrame:
			fs.botSpeaking = true
			fs.stopTimerLocked()
		case *frames.BotStoppedSpeakingFrame:
			fs.botSpeaking = false
			fs.rescheduleLocked(fs.cfg.Delay)
		case *frames.FunctionCallInProgressFrame:
			if len(fs.inFlight) == 0 {
				fs.stepsEmitted = 0
			}
			fs.inFlight[f.ToolCallID] = struct{}{}
			fs.rescheduleLocked(fs.cfg.Delay)
		case *frames.FunctionCallResultFrame:
			delete(fs.inFlight, f.ToolCallID)
			if len(fs.inFlight) == 0 {
				fs.stopTimerLocked()
				fs.stepsEmitted = 0
			}
		case *frames.InterruptionFrame, *frames.EndFrame, *frames.CancelFrame:
			clear(fs.inFlight)
			fs.stopTimerLocked()
			fs.stepsEmitted = 0
		}
		fs.mu.Unlock()
	}
	return fs.PushFrame(ctx, frame, dir)
}
