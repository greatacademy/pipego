package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// FallbackCandidate pairs a named provider handler with an optional async health probe.
type FallbackCandidate struct {
	Name string
	// Execute runs one turn/request against the provider, calling emit for each
	// produced output frame. Returning a non-nil error triggers failover unless
	// output has already been emitted and RetryOnChunkSent is false.
	Execute func(ctx context.Context, input frames.Frame, emit func(frames.Frame) error) error
	// Probe is invoked asynchronously in the background after a provider fails
	// to detect when it becomes healthy again.
	Probe func(ctx context.Context) error
}

// FallbackConfig configures a multi-provider FallbackProcessor.
type FallbackConfig struct {
	// AttemptTimeout bounds the total duration of a single provider attempt.
	AttemptTimeout time.Duration
	// FirstTokenTimeout fails over when a provider emits no output frame within
	// this window even if the connection stays open. Zero disables it.
	FirstTokenTimeout time.Duration
	// RetryOnChunkSent allows failover even after one or more output frames were
	// already emitted downstream (default false to prevent duplicate speech).
	RetryOnChunkSent bool
	// Sticky keeps using the currently healthy backup provider until it fails
	// instead of immediately switching back when a higher-priority provider recovers.
	Sticky bool
	// RecoveryInterval controls how often background recovery probes run.
	RecoveryInterval time.Duration
	// Match determines which downstream frames trigger the fallback candidates
	// (defaults to every non-system DataFrame).
	Match func(frames.Frame) bool
	// OnAvailabilityChanged fires whenever a candidate transitions between available and unavailable.
	OnAvailabilityChanged func(name string, available bool)
}

type candidateState struct {
	candidate   FallbackCandidate
	available   bool
	recovering  bool
	selectionID uint64
}

// FallbackProcessor wraps multiple ordered AI service candidates behind a
// circuit-breaker failover policy inspired by LiveKit Agents' FallbackAdapter.
type FallbackProcessor struct {
	*BaseProcessor
	cfg FallbackConfig

	mu           sync.Mutex
	states       []*candidateState
	selectionSeq uint64
	activeName   string
	probeCtx     context.Context
	probeCancel  context.CancelFunc
}

// NewFallbackProcessor creates a FallbackProcessor over candidates in priority order.
func NewFallbackProcessor(name string, cfg FallbackConfig, candidates ...FallbackCandidate) (*FallbackProcessor, error) {
	if len(candidates) == 0 {
		return nil, errors.New("at least one fallback candidate is required")
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = 10 * time.Second
	}
	if cfg.RecoveryInterval <= 0 {
		cfg.RecoveryInterval = 2 * time.Second
	}
	states := make([]*candidateState, len(candidates))
	for i, c := range candidates {
		states[i] = &candidateState{candidate: c, available: true}
	}
	fp := &FallbackProcessor{
		cfg:        cfg,
		states:     states,
		activeName: candidates[0].Name,
	}
	fp.BaseProcessor = NewBaseProcessor(name, fp.handleFrame)
	return fp, nil
}

// Start starts the processor loop.
func (fp *FallbackProcessor) Start(ctx context.Context) error {
	pctx, cancel := context.WithCancel(ctx)
	fp.mu.Lock()
	fp.probeCtx = pctx
	fp.probeCancel = cancel
	fp.mu.Unlock()
	if err := fp.BaseProcessor.Start(pctx); err != nil {
		cancel()
		return err
	}
	return nil
}

// Stop cancels any active recovery probes and stops the processor.
func (fp *FallbackProcessor) Stop(ctx context.Context) error {
	fp.mu.Lock()
	cancel := fp.probeCancel
	fp.probeCancel = nil
	fp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return fp.BaseProcessor.Stop(ctx)
}

// ActiveProvider returns the name of the candidate that most recently served a request.
func (fp *FallbackProcessor) ActiveProvider() string {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return fp.activeName
}

// IsAvailable reports whether candidate index idx is currently marked available.
func (fp *FallbackProcessor) IsAvailable(idx int) bool {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if idx < 0 || idx >= len(fp.states) {
		return false
	}
	return fp.states[idx].available
}

func (fp *FallbackProcessor) candidateOrder() []int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	n := len(fp.states)
	order := make([]int, n)
	for i := range n {
		order[i] = i
	}
	if fp.cfg.Sticky {
		best := -1
		var bestSel uint64
		for i, st := range fp.states {
			if st.available && st.selectionID > bestSel {
				bestSel = st.selectionID
				best = i
			}
		}
		if best > 0 {
			copy(order[1:best+1], order[0:best])
			order[0] = best
		}
	}
	// Try currently available candidates first, then unavailable ones as last resort.
	avail := make([]int, 0, n)
	unavail := make([]int, 0, n)
	for _, idx := range order {
		if fp.states[idx].available {
			avail = append(avail, idx)
		} else {
			unavail = append(unavail, idx)
		}
	}
	return append(avail, unavail...)
}

func (fp *FallbackProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return fp.PushFrame(ctx, frame, dir)
	}
	shouldHandle := false
	if fp.cfg.Match != nil {
		shouldHandle = fp.cfg.Match(frame)
	} else {
		_, shouldHandle = frame.(frames.DataFrame)
	}
	if !shouldHandle {
		return fp.PushFrame(ctx, frame, dir)
	}

	order := fp.candidateOrder()
	var lastErr error
	for _, idx := range order {
		fp.mu.Lock()
		st := fp.states[idx]
		cand := st.candidate
		fp.mu.Unlock()

		emittedAny := false
		err := fp.runAttempt(ctx, cand, frame, func(out frames.Frame) error {
			emittedAny = true
			return fp.PushFrame(ctx, out, Downstream)
		})
		if err == nil {
			fp.mu.Lock()
			wasDown := !st.available
			st.available = true
			fp.selectionSeq++
			st.selectionID = fp.selectionSeq
			fp.activeName = cand.Name
			fp.mu.Unlock()
			if wasDown && fp.cfg.OnAvailabilityChanged != nil {
				fp.cfg.OnAvailabilityChanged(cand.Name, true)
			}
			return nil
		}

		lastErr = err
		fp.markUnavailable(idx)
		if emittedAny && !fp.cfg.RetryOnChunkSent {
			break
		}
	}
	if lastErr != nil {
		_ = fp.PushError(ctx, fmt.Sprintf("all fallback candidates failed: %v", lastErr), lastErr, false)
	}
	return nil
}

func (fp *FallbackProcessor) runAttempt(
	parentCtx context.Context,
	cand FallbackCandidate,
	input frames.Frame,
	emit func(frames.Frame) error,
) error {
	attemptCtx, cancel := context.WithTimeout(parentCtx, fp.cfg.AttemptTimeout)
	defer cancel()

	var firstTimer *time.Timer
	var firstTimedOut sync.Once
	timedOutErr := make(chan error, 1)

	if fp.cfg.FirstTokenTimeout > 0 {
		firstTimer = time.AfterFunc(fp.cfg.FirstTokenTimeout, func() {
			firstTimedOut.Do(func() {
				timedOutErr <- fmt.Errorf("%s exceeded first-token timeout (%v)", cand.Name, fp.cfg.FirstTokenTimeout)
				cancel()
			})
		})
		defer firstTimer.Stop()
	}

	wrappedEmit := func(out frames.Frame) error {
		if firstTimer != nil {
			firstTimer.Stop()
		}
		return emit(out)
	}

	err := cand.Execute(attemptCtx, input, wrappedEmit)
	select {
	case fte := <-timedOutErr:
		return fte
	default:
		return err
	}
}

func (fp *FallbackProcessor) markUnavailable(idx int) {
	fp.mu.Lock()
	st := fp.states[idx]
	changed := st.available
	st.available = false
	needProbe := !st.recovering && st.candidate.Probe != nil
	if needProbe {
		st.recovering = true
	}
	name := st.candidate.Name
	probeFn := st.candidate.Probe
	fp.mu.Unlock()

	if changed && fp.cfg.OnAvailabilityChanged != nil {
		fp.cfg.OnAvailabilityChanged(name, false)
	}
	if needProbe {
		fp.mu.Lock()
		pctx := fp.probeCtx
		fp.mu.Unlock()
		if pctx == nil {
			pctx = context.Background()
		}
		fp.Go(func() {
			fp.recoveryLoop(pctx, idx, name, probeFn)
		})
	}
}

func (fp *FallbackProcessor) recoveryLoop(ctx context.Context, idx int, name string, probe func(context.Context) error) {
	ticker := time.NewTicker(fp.cfg.RecoveryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pctx, cancel := context.WithTimeout(ctx, fp.cfg.AttemptTimeout)
			err := probe(pctx)
			cancel()
			if err == nil {
				fp.mu.Lock()
				st := fp.states[idx]
				st.available = true
				st.recovering = false
				fp.mu.Unlock()
				if fp.cfg.OnAvailabilityChanged != nil {
					fp.cfg.OnAvailabilityChanged(name, true)
				}
				return
			}
		}
	}
}
