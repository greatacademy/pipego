package pipeline

import (
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// ErrorObserver collects upstream ErrorFrames emitted during a pipeline run.
type ErrorObserver struct {
	mu     sync.Mutex
	seen   map[uint64]struct{}
	errors []*frames.ErrorFrame
	onErr  func(*frames.ErrorFrame)
}

// NewErrorObserver creates an ErrorObserver with an optional callback.
func NewErrorObserver(onErr func(*frames.ErrorFrame)) *ErrorObserver {
	return &ErrorObserver{seen: make(map[uint64]struct{}), onErr: onErr}
}

// OnProcessFrame ignores process events.
func (o *ErrorObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame captures deduplicated ErrorFrames.
func (o *ErrorObserver) OnPushFrame(ev FrameEvent) {
	ef, ok := ev.Frame.(*frames.ErrorFrame)
	if !ok {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ef.ID()]; dup {
		o.mu.Unlock()
		return
	}
	o.seen[ef.ID()] = struct{}{}
	o.errors = append(o.errors, ef)
	cb := o.onErr
	o.mu.Unlock()
	if cb != nil {
		cb(ef)
	}
}

// Errors returns a snapshot of all captured ErrorFrames.
func (o *ErrorObserver) Errors() []*frames.ErrorFrame {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]*frames.ErrorFrame(nil), o.errors...)
}

// SpeakingObserver tracks user and bot speaking state transitions.
type SpeakingObserver struct {
	mu           sync.Mutex
	seen         map[uint64]struct{}
	userSpeaking bool
	botSpeaking  bool
	onChange     func(userSpeaking, botSpeaking bool)
}

// NewSpeakingObserver creates a SpeakingObserver.
func NewSpeakingObserver(onChange func(userSpeaking, botSpeaking bool)) *SpeakingObserver {
	return &SpeakingObserver{seen: make(map[uint64]struct{}), onChange: onChange}
}

// OnProcessFrame ignores process events.
func (o *SpeakingObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame updates user/bot speaking state on speaking boundary frames.
func (o *SpeakingObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	changed := false
	switch ev.Frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		o.userSpeaking = true
		changed = true
	case *frames.UserStoppedSpeakingFrame:
		o.userSpeaking = false
		changed = true
	case *frames.BotStartedSpeakingFrame:
		o.botSpeaking = true
		changed = true
	case *frames.BotStoppedSpeakingFrame:
		o.botSpeaking = false
		changed = true
	}
	if changed {
		o.seen[ev.Frame.ID()] = struct{}{}
	}
	u, b, cb := o.userSpeaking, o.botSpeaking, o.onChange
	o.mu.Unlock()
	if changed && cb != nil {
		cb(u, b)
	}
}

// State returns (userSpeaking, botSpeaking).
func (o *SpeakingObserver) State() (bool, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.userSpeaking, o.botSpeaking
}

// UserBotLatencyObserver measures the elapsed time from UserStoppedSpeakingFrame
// to the next BotStartedSpeakingFrame.
type UserBotLatencyObserver struct {
	mu          sync.Mutex
	seen        map[uint64]struct{}
	userStopped time.Time
	latencies   []time.Duration
	onLatency   func(time.Duration)
}

// NewUserBotLatencyObserver creates a UserBotLatencyObserver.
func NewUserBotLatencyObserver(onLatency func(time.Duration)) *UserBotLatencyObserver {
	return &UserBotLatencyObserver{seen: make(map[uint64]struct{}), onLatency: onLatency}
}

// OnProcessFrame ignores process events.
func (o *UserBotLatencyObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame records user-to-bot turnaround latency.
func (o *UserBotLatencyObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	var measured time.Duration
	var fire bool
	switch ev.Frame.(type) {
	case *frames.UserStoppedSpeakingFrame:
		o.seen[ev.Frame.ID()] = struct{}{}
		o.userStopped = time.Now()
	case *frames.BotStartedSpeakingFrame:
		o.seen[ev.Frame.ID()] = struct{}{}
		if !o.userStopped.IsZero() {
			measured = time.Since(o.userStopped)
			o.latencies = append(o.latencies, measured)
			o.userStopped = time.Time{}
			fire = true
		}
	}
	cb := o.onLatency
	o.mu.Unlock()
	if fire && cb != nil {
		cb(measured)
	}
}

// Latencies returns all recorded user-to-bot turnaround latencies.
func (o *UserBotLatencyObserver) Latencies() []time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]time.Duration(nil), o.latencies...)
}

// TurnRecord captures a single conversational turn tracked by TurnTrackingObserver.
type TurnRecord struct {
	TurnNumber  int
	StartedAt   time.Time
	EndedAt     time.Time
	Interrupted bool
}

// TurnTrackingObserver tracks conversational turns from UserStartedSpeakingFrame
// through BotStoppedSpeakingFrame or InterruptionFrame.
type TurnTrackingObserver struct {
	mu      sync.Mutex
	seen    map[uint64]struct{}
	current *TurnRecord
	turns   []TurnRecord
}

// NewTurnTrackingObserver creates a TurnTrackingObserver.
func NewTurnTrackingObserver() *TurnTrackingObserver {
	return &TurnTrackingObserver{seen: make(map[uint64]struct{})}
}

// OnProcessFrame ignores process events.
func (o *TurnTrackingObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame updates turn boundaries.
func (o *TurnTrackingObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		return
	}
	switch ev.Frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		o.seen[ev.Frame.ID()] = struct{}{}
		if o.current != nil {
			o.current.EndedAt = time.Now()
			o.current.Interrupted = true
			o.turns = append(o.turns, *o.current)
		}
		o.current = &TurnRecord{
			TurnNumber: len(o.turns) + 1,
			StartedAt:  time.Now(),
		}
	case *frames.BotStoppedSpeakingFrame:
		o.seen[ev.Frame.ID()] = struct{}{}
		if o.current != nil {
			o.current.EndedAt = time.Now()
			o.turns = append(o.turns, *o.current)
			o.current = nil
		}
	}
}

// Turns returns all completed turns.
func (o *TurnTrackingObserver) Turns() []TurnRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]TurnRecord(nil), o.turns...)
}

// FunctionCallRecord tracks a single LLM tool invocation.
type FunctionCallRecord struct {
	ToolCallID   string
	FunctionName string
	StartedAt    time.Time
	CompletedAt  time.Time
	Result       any
}

// FunctionCallObserver tracks FunctionCallInProgressFrame and FunctionCallResultFrame pairs.
type FunctionCallObserver struct {
	mu      sync.Mutex
	seen    map[uint64]struct{}
	active  map[string]*FunctionCallRecord
	history []FunctionCallRecord
}

// NewFunctionCallObserver creates a FunctionCallObserver.
func NewFunctionCallObserver() *FunctionCallObserver {
	return &FunctionCallObserver{
		seen:   make(map[uint64]struct{}),
		active: make(map[string]*FunctionCallRecord),
	}
}

// OnProcessFrame ignores process events.
func (o *FunctionCallObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame records tool call start and completion.
func (o *FunctionCallObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		return
	}
	switch f := ev.Frame.(type) {
	case *frames.FunctionCallInProgressFrame:
		o.seen[f.ID()] = struct{}{}
		o.active[f.ToolCallID] = &FunctionCallRecord{
			ToolCallID:   f.ToolCallID,
			FunctionName: f.FunctionName,
			StartedAt:    time.Now(),
		}
	case *frames.FunctionCallResultFrame:
		o.seen[f.ID()] = struct{}{}
		rec, ok := o.active[f.ToolCallID]
		if !ok {
			rec = &FunctionCallRecord{ToolCallID: f.ToolCallID, FunctionName: f.FunctionName}
		}
		delete(o.active, f.ToolCallID)
		rec.CompletedAt = time.Now()
		rec.Result = f.Result
		o.history = append(o.history, *rec)
	}
}

// History returns all completed function call records.
func (o *FunctionCallObserver) History() []FunctionCallRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]FunctionCallRecord(nil), o.history...)
}

// StartupTimingObserver records elapsed time from StartFrame until the first
// non-system frame is pushed.
type StartupTimingObserver struct {
	mu      sync.Mutex
	seen    map[uint64]struct{}
	started time.Time
	elapsed time.Duration
	done    bool
}

// NewStartupTimingObserver creates a StartupTimingObserver.
func NewStartupTimingObserver() *StartupTimingObserver {
	return &StartupTimingObserver{seen: make(map[uint64]struct{})}
}

// OnProcessFrame ignores process events.
func (o *StartupTimingObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame measures pipeline startup latency.
func (o *StartupTimingObserver) OnPushFrame(ev FrameEvent) {
	if ev.Frame == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.done {
		return
	}
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		return
	}
	o.seen[ev.Frame.ID()] = struct{}{}
	if _, isStart := ev.Frame.(*frames.StartFrame); isStart {
		if o.started.IsZero() {
			o.started = time.Now()
		}
		return
	}
	if !o.started.IsZero() {
		o.elapsed = time.Since(o.started)
		o.done = true
	}
}

// StartupDuration returns the measured startup duration.
func (o *StartupTimingObserver) StartupDuration() (time.Duration, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.elapsed, o.done
}

// ServiceMetricsObserver aggregates MetricsData samples from MetricsFrames.
type ServiceMetricsObserver struct {
	mu      sync.Mutex
	seen    map[uint64]struct{}
	samples []frames.MetricsData
}

// NewServiceMetricsObserver creates a ServiceMetricsObserver.
func NewServiceMetricsObserver() *ServiceMetricsObserver {
	return &ServiceMetricsObserver{seen: make(map[uint64]struct{})}
}

// OnProcessFrame ignores process events.
func (o *ServiceMetricsObserver) OnProcessFrame(FrameEvent) {}

// OnPushFrame collects deduplicated MetricsFrames.
func (o *ServiceMetricsObserver) OnPushFrame(ev FrameEvent) {
	mf, ok := ev.Frame.(*frames.MetricsFrame)
	if !ok {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, dup := o.seen[mf.ID()]; dup {
		return
	}
	o.seen[mf.ID()] = struct{}{}
	o.samples = append(o.samples, mf.Data...)
}

// Samples returns all collected MetricsData records.
func (o *ServiceMetricsObserver) Samples() []frames.MetricsData {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]frames.MetricsData(nil), o.samples...)
}
