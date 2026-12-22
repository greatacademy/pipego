package pipeline

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ConnectionPoolConfig configures a generic pre-warmed persistent ConnectionPool.
type ConnectionPoolConfig[T comparable] struct {
	// MaxSessionDuration forces rotation of idle connections older than this duration.
	// Zero disables age-based rotation.
	MaxSessionDuration time.Duration
	// MarkRefreshedOnGet resets a connection's age timestamp whenever Acquire reuses it.
	MarkRefreshedOnGet bool
	// Connect creates a fresh connection (e.g. WebSocket dial or HTTP/2 stream setup).
	Connect func(ctx context.Context) (T, error)
	// Close tears down a connection cleanly.
	Close func(ctx context.Context, conn T) error
	// Now allows injecting a deterministic clock in tests (defaults to time.Now).
	Now func() time.Time
}

// ConnectionPool manages pre-warmed persistent connections (such as provider
// WebSockets) with age-based rotation and invalidation generation tracking so
// runtime settings changes never hand out stale sockets (inspired by LiveKit
// Agents' utils/connection_pool.py).
type ConnectionPool[T comparable] struct {
	cfg ConnectionPoolConfig[T]

	mu            sync.Mutex
	connectedAt   map[T]time.Time
	available     []T
	checkedOut    map[T]struct{}
	retired       map[T]struct{}
	invalidations uint64
	closed        bool
}

// NewConnectionPool creates a ConnectionPool.
func NewConnectionPool[T comparable](cfg ConnectionPoolConfig[T]) (*ConnectionPool[T], error) {
	if cfg.Connect == nil {
		return nil, errors.New("ConnectionPool requires a Connect callback")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &ConnectionPool[T]{
		cfg:         cfg,
		connectedAt: make(map[T]time.Time),
		checkedOut:  make(map[T]struct{}),
		retired:     make(map[T]struct{}),
	}, nil
}

// Prewarm opens one connection in advance if none is currently idle in the pool,
// eliminating cold TLS/WebSocket handshake latency on the first utterance.
func (p *ConnectionPool[T]) Prewarm(ctx context.Context) error {
	p.mu.Lock()
	if p.closed || len(p.available) > 0 {
		p.mu.Unlock()
		return nil
	}
	gen := p.invalidations
	p.mu.Unlock()

	conn, err := p.cfg.Connect(ctx)
	if err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed || p.invalidations != gen {
		p.mu.Unlock()
		p.closeConn(context.Background(), conn)
		return nil
	}
	p.connectedAt[conn] = p.cfg.Now()
	p.available = append(p.available, conn)
	p.mu.Unlock()
	return nil
}

// Acquire returns a fresh or reused warm connection from the pool, rotating any
// idle connections that exceeded MaxSessionDuration. Returns reused=true when
// an existing pooled connection was handed out.
func (p *ConnectionPool[T]) Acquire(ctx context.Context) (T, bool, error) {
	var zero T
	var toClose []T

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return zero, false, errors.New("connection pool closed")
	}
	now := p.cfg.Now()
	for len(p.available) > 0 {
		last := len(p.available) - 1
		conn := p.available[last]
		p.available = p.available[:last]

		if p.cfg.MaxSessionDuration > 0 && now.Sub(p.connectedAt[conn]) > p.cfg.MaxSessionDuration {
			delete(p.connectedAt, conn)
			toClose = append(toClose, conn)
			continue
		}
		if p.cfg.MarkRefreshedOnGet {
			p.connectedAt[conn] = now
		}
		p.checkedOut[conn] = struct{}{}
		p.mu.Unlock()
		for _, c := range toClose {
			p.closeConn(ctx, c)
		}
		return conn, true, nil
	}
	p.mu.Unlock()

	for _, c := range toClose {
		p.closeConn(ctx, c)
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return zero, false, errors.New("connection pool closed")
		}
		gen := p.invalidations
		p.mu.Unlock()

		conn, err := p.cfg.Connect(ctx)
		if err != nil {
			return zero, false, err
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			p.closeConn(context.Background(), conn)
			return zero, false, errors.New("connection pool closed")
		}
		if p.invalidations != gen {
			// Configuration changed while the handshake was in flight; discard and redial.
			p.mu.Unlock()
			p.closeConn(context.Background(), conn)
			continue
		}
		p.connectedAt[conn] = p.cfg.Now()
		p.checkedOut[conn] = struct{}{}
		p.mu.Unlock()
		return conn, false, nil
	}
}

// Release returns conn to the pool, or closes it immediately if the pool was
// invalidated or closed while conn was checked out.
func (p *ConnectionPool[T]) Release(conn T) {
	p.mu.Lock()
	delete(p.checkedOut, conn)
	_, isRetired := p.retired[conn]
	delete(p.retired, conn)
	_, stillOpen := p.connectedAt[conn]
	if p.closed || isRetired {
		delete(p.connectedAt, conn)
		p.mu.Unlock()
		if stillOpen {
			p.closeConn(context.Background(), conn)
		}
		return
	}
	if stillOpen {
		p.available = append(p.available, conn)
	}
	p.mu.Unlock()
}

// Discard removes a broken connection from the pool and closes it at most once.
func (p *ConnectionPool[T]) Discard(conn T) {
	p.mu.Lock()
	delete(p.checkedOut, conn)
	delete(p.retired, conn)
	_, stillOpen := p.connectedAt[conn]
	delete(p.connectedAt, conn)
	p.mu.Unlock()
	if stillOpen {
		p.closeConn(context.Background(), conn)
	}
}

// Invalidate bumps the generation counter, closes all currently idle connections,
// marks in-use connections as retired so they close on Release, and causes any
// in-flight handshakes to be discarded and redialed with updated settings.
func (p *ConnectionPool[T]) Invalidate() {
	p.mu.Lock()
	p.invalidations++
	idle := append([]T(nil), p.available...)
	p.available = p.available[:0]
	for _, c := range idle {
		delete(p.connectedAt, c)
	}
	for c := range p.checkedOut {
		p.retired[c] = struct{}{}
	}
	p.mu.Unlock()

	for _, c := range idle {
		p.closeConn(context.Background(), c)
	}
}

// Close shuts down the pool and closes all idle and retired connections
// (matching LiveKit Agents' ConnectionPool.aclose semantics). Any remaining
// active checked-out connections will be closed once Release or Discard is called.
func (p *ConnectionPool[T]) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	toClose := append([]T(nil), p.available...)
	p.available = p.available[:0]
	for c := range p.retired {
		toClose = append(toClose, c)
		delete(p.retired, c)
		delete(p.checkedOut, c)
	}
	for _, c := range toClose {
		delete(p.connectedAt, c)
	}
	p.mu.Unlock()

	for _, c := range toClose {
		p.closeConn(ctx, c)
	}
	return nil
}

func (p *ConnectionPool[T]) closeConn(ctx context.Context, conn T) {
	if p.cfg.Close != nil {
		_ = p.cfg.Close(ctx, conn)
	}
}
