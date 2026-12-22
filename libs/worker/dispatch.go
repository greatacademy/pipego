package worker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultHealthGracePeriod matches LiveKit Agents' 30s grace window during
// transient upstream bus/WebSocket reconnects before reporting HTTP 503.
const DefaultHealthGracePeriod = 30 * time.Second

// AdvanceAttempt returns a monotonically advancing attempt timestamp across
// distributed nodes even under clock skew: max(now, prev+1).
func AdvanceAttempt(prev, now int64) int64 {
	if now > prev {
		return now
	}
	return prev + 1
}

// FormatJobAttempt formats a job ID and monotonic attempt number as "<jobID>:<attempt>".
func FormatJobAttempt(jobID string, attempt int64) string {
	return jobID + ":" + strconv.FormatInt(attempt, 10)
}

// ParseJobAttempt parses a string produced by FormatJobAttempt.
func ParseJobAttempt(s string) (string, int64, bool) {
	i := strings.LastIndexByte(s, ':')
	if i <= 0 {
		return "", 0, false
	}
	attempt, err := strconv.ParseInt(s[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return s[:i], attempt, true
}

// AttemptFence tracks the latest accepted attempt per job ID and rejects stale
// retries arriving out-of-order from slower or partitioned nodes.
type AttemptFence struct {
	mu     sync.Mutex
	latest map[string]int64
}

// NewAttemptFence creates an AttemptFence.
func NewAttemptFence() *AttemptFence {
	return &AttemptFence{latest: make(map[string]int64)}
}

// Accept records attempt for jobID and returns true if attempt is strictly newer
// than any previously accepted attempt for that jobID.
func (f *AttemptFence) Accept(jobID string, attempt int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if prev, ok := f.latest[jobID]; ok && attempt <= prev {
		return false
	}
	f.latest[jobID] = attempt
	return true
}

// Release removes tracking state for a completed jobID.
func (f *AttemptFence) Release(jobID string) {
	f.mu.Lock()
	delete(f.latest, jobID)
	f.mu.Unlock()
}

// JobTokenClaims scopes a short-lived job token to a specific job, attempt, and worker.
type JobTokenClaims struct {
	JobID      string `json:"job_id"`
	Attempt    int64  `json:"attempt"`
	WorkerName string `json:"worker"`
	ExpiresAt  int64  `json:"exp"`
}

// JobTokenIssuer mints and verifies HMAC-SHA256 per-job scoped tokens.
type JobTokenIssuer struct {
	secret []byte
}

// NewJobTokenIssuer creates a JobTokenIssuer with secret.
func NewJobTokenIssuer(secret []byte) (*JobTokenIssuer, error) {
	if len(secret) == 0 {
		return nil, errors.New("job token secret must not be empty")
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &JobTokenIssuer{secret: cp}, nil
}

// Issue signs claims with HMAC-SHA256 and returns a compact `<b64payload>.<b64sig>` token.
func (j *JobTokenIssuer) Issue(claims JobTokenClaims) (string, error) {
	raw, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, j.secret)
	_, _ = mac.Write([]byte(payload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return payload + "." + sig, nil
}

// Verify validates the HMAC signature and expiration timestamp of token at now.
func (j *JobTokenIssuer) Verify(token string, now time.Time) (JobTokenClaims, error) {
	payload, sig, ok := strings.Cut(token, ".")
	if !ok || payload == "" || sig == "" {
		return JobTokenClaims{}, errors.New("malformed job token")
	}
	mac := hmac.New(sha256.New, j.secret)
	_, _ = mac.Write([]byte(payload))
	expected := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(sig), []byte(expected)) {
		return JobTokenClaims{}, errors.New("invalid job token signature")
	}
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return JobTokenClaims{}, fmt.Errorf("decode job token payload: %w", err)
	}
	var claims JobTokenClaims
	if err := json.Unmarshal(raw, &claims); err != nil {
		return JobTokenClaims{}, fmt.Errorf("unmarshal job token claims: %w", err)
	}
	if claims.ExpiresAt > 0 && now.Unix() > claims.ExpiresAt {
		return JobTokenClaims{}, errors.New("job token expired")
	}
	return claims, nil
}

// MovingAverage computes a sliding-window arithmetic mean for smoothing CPU/session load.
type MovingAverage struct {
	mu      sync.Mutex
	samples []float64
	head    int
	count   int
	sum     float64
}

// NewMovingAverage creates a MovingAverage over windowSize samples (default 5).
func NewMovingAverage(windowSize int) *MovingAverage {
	if windowSize <= 0 {
		windowSize = 5
	}
	return &MovingAverage{samples: make([]float64, windowSize)}
}

// AddSample records a new sample and returns the updated sliding-window average.
func (m *MovingAverage) AddSample(v float64) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.count == len(m.samples) {
		m.sum -= m.samples[m.head]
	} else {
		m.count++
	}
	m.samples[m.head] = v
	m.sum += v
	m.head = (m.head + 1) % len(m.samples)
	return m.sum / float64(m.count)
}

// Average returns the current sliding-window average (0 if no samples recorded).
func (m *MovingAverage) Average() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.count == 0 {
		return 0
	}
	return m.sum / float64(m.count)
}

// WorkerNodeStatus represents a single worker replica's live load and health state.
type WorkerNodeStatus struct {
	Name           string
	Load           float64 // normalized load in [0, 1+] (e.g. activeSessions/max or CPU util)
	Draining       bool
	Connected      bool
	DisconnectedAt time.Time
}

// WorkerHealth tracks connectivity grace period, smoothed load, and K8s draining state
// for a WorkerRunner / AgentServer.
type WorkerHealth struct {
	GracePeriod   time.Duration
	LoadThreshold float64

	mu             sync.Mutex
	connected      bool
	disconnectedAt time.Time
	draining       bool
	loadAvg        *MovingAverage
}

// NewWorkerHealth creates a WorkerHealth tracker with LiveKit-inspired defaults
// (30s reconnect grace period, 0.7 load threshold, 5-sample moving average).
func NewWorkerHealth(gracePeriod time.Duration, loadThreshold float64) *WorkerHealth {
	if gracePeriod <= 0 {
		gracePeriod = DefaultHealthGracePeriod
	}
	if loadThreshold <= 0 {
		loadThreshold = 0.7
	}
	return &WorkerHealth{
		GracePeriod:   gracePeriod,
		LoadThreshold: loadThreshold,
		connected:     true,
		loadAvg:       NewMovingAverage(5),
	}
}

// MarkConnected records an active bus/control-plane connection.
func (h *WorkerHealth) MarkConnected() {
	h.mu.Lock()
	h.connected = true
	h.disconnectedAt = time.Time{}
	h.mu.Unlock()
}

// MarkDisconnected records when the worker lost its bus/control-plane connection.
func (h *WorkerHealth) MarkDisconnected(at time.Time) {
	h.mu.Lock()
	if h.connected {
		h.connected = false
		h.disconnectedAt = at
	}
	h.mu.Unlock()
}

// StartDraining marks the worker as draining so it stops accepting new jobs while
// in-flight calls complete cleanly.
func (h *WorkerHealth) StartDraining() {
	h.mu.Lock()
	h.draining = true
	h.mu.Unlock()
}

// IsDraining reports whether the worker is draining.
func (h *WorkerHealth) IsDraining() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.draining
}

// RecordLoad adds a load sample (e.g. CPU utilization or active-session ratio)
// and returns the smoothed moving average.
func (h *WorkerHealth) RecordLoad(v float64) float64 {
	return h.loadAvg.AddSample(v)
}

// Load returns the current smoothed load.
func (h *WorkerHealth) Load() float64 {
	return h.loadAvg.Average()
}

// IsHealthy reports whether Kubernetes liveness/readiness should treat this worker
// as healthy at now, honoring GracePeriod during brief transient reconnects.
func (h *WorkerHealth) IsHealthy(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.connected {
		return true
	}
	if h.disconnectedAt.IsZero() {
		return false
	}
	return now.Sub(h.disconnectedAt) <= h.GracePeriod
}

// AcceptingJobs reports whether the worker can accept new session dispatches at now.
func (h *WorkerHealth) AcceptingJobs(now time.Time) bool {
	h.mu.Lock()
	draining := h.draining
	connected := h.connected
	h.mu.Unlock()
	if draining || !connected || !h.IsHealthy(now) {
		return false
	}
	return h.loadAvg.Average() < h.LoadThreshold
}

// SelectLeastLoadedWorker filters out disconnected, draining, and overloaded
// (>= loadLimit) replicas and returns the healthy worker with the lowest load
// (inspired by LiveKit's SystemLoadSelector).
func SelectLeastLoadedWorker(nodes []WorkerNodeStatus, loadLimit float64) (WorkerNodeStatus, error) {
	if loadLimit <= 0 {
		loadLimit = 0.85
	}
	found := false
	var best WorkerNodeStatus
	for _, n := range nodes {
		if !n.Connected || n.Draining || n.Load >= loadLimit {
			continue
		}
		if !found || n.Load < best.Load {
			best = n
			found = true
		}
	}
	if !found {
		return WorkerNodeStatus{}, errors.New("no available worker below load threshold")
	}
	return best, nil
}
