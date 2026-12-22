package client

import (
	"errors"
	"sync"
	"time"
)

// ErrOfferRefused indicates the signaling server returned a non-retryable 4xx status
// (matching @pipecat-ai/small-webrtc-transport's isOfferRefused guard).
var ErrOfferRefused = errors.New("signaling offer refused by server (4xx)")

// HeldBackoff implements exponential reconnect backoff with a minimum healthy
// hold window (HeldDuration, default 1s — inspired by @pipecat-ai/moq-transport's
// RELAY_HELD_MS). If a connection drops before surviving HeldDuration, backoff
// continues escalating instead of resetting to Initial, preventing tight reconnect
// storms against a flapping gateway.
type HeldBackoff struct {
	Initial      time.Duration
	Max          time.Duration
	HeldDuration time.Duration

	mu          sync.Mutex
	current     time.Duration
	connectedAt time.Time
}

// NewHeldBackoff creates a HeldBackoff with defaults (500ms initial, 20s max, 1s held).
func NewHeldBackoff(initial, maxDelay, held time.Duration) *HeldBackoff {
	if initial <= 0 {
		initial = 500 * time.Millisecond
	}
	if maxDelay < initial {
		maxDelay = 20 * time.Second
	}
	if held <= 0 {
		held = time.Second
	}
	return &HeldBackoff{
		Initial:      initial,
		Max:          maxDelay,
		HeldDuration: held,
		current:      initial,
	}
}

// MarkConnected records the timestamp when the session became active.
func (b *HeldBackoff) MarkConnected(now time.Time) {
	b.mu.Lock()
	b.connectedAt = now
	b.mu.Unlock()
}

// OnDisconnect computes the next retry delay given the disconnect time now.
// If the session survived at least HeldDuration since MarkConnected, backoff resets
// to Initial; otherwise it escalates (doubling up to Max).
func (b *HeldBackoff) OnDisconnect(now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.connectedAt.IsZero() && now.Sub(b.connectedAt) >= b.HeldDuration {
		b.current = b.Initial
		b.connectedAt = time.Time{}
		return b.current
	}
	delay := b.current
	b.current = min(b.current*2, b.Max)
	b.connectedAt = time.Time{}
	return delay
}
