package pipeline_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestConnectionPoolPrewarmRotateAndInvalidate(t *testing.T) {
	var seq atomic.Int64
	var mu sync.Mutex
	closed := map[int64]bool{}
	now := time.Unix(1000, 0)

	pool, err := pipeline.NewConnectionPool(pipeline.ConnectionPoolConfig[int64]{
		MaxSessionDuration: 30 * time.Second,
		Connect: func(_ context.Context) (int64, error) {
			return seq.Add(1), nil
		},
		Close: func(_ context.Context, id int64) error {
			mu.Lock()
			closed[id] = true
			mu.Unlock()
			return nil
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewConnectionPool: %v", err)
	}
	defer func() { _ = pool.Close(context.Background()) }()

	// 1. Prewarm opens conn #1; Acquire reuses it without dialing.
	if err := pool.Prewarm(t.Context()); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	c1, reused, err := pool.Acquire(t.Context())
	if err != nil || !reused || c1 != 1 {
		t.Fatalf("Acquire prewarmed: id=%d reused=%v err=%v", c1, reused, err)
	}

	// 2. Invalidate while c1 is checked out -> c1 stays open until Release, then closes.
	pool.Invalidate()
	mu.Lock()
	closedWhileInUse := closed[1]
	mu.Unlock()
	if closedWhileInUse {
		t.Fatalf("Invalidate must not close a connection still in use")
	}
	pool.Release(c1)
	mu.Lock()
	c1Closed := closed[1]
	mu.Unlock()
	if !c1Closed {
		t.Fatalf("expected retired conn #1 to close on Release")
	}

	// 3. Acquire dials fresh conn #2, release it, then advance clock past MaxSessionDuration -> rotates to #3.
	c2, reused, err := pool.Acquire(t.Context())
	if err != nil || reused || c2 != 2 {
		t.Fatalf("Acquire after invalidate: id=%d reused=%v err=%v", c2, reused, err)
	}
	pool.Release(c2)

	now = now.Add(45 * time.Second)
	c3, reused, err := pool.Acquire(t.Context())
	if err != nil || reused || c3 != 3 {
		t.Fatalf("Acquire after expiry: id=%d reused=%v err=%v", c3, reused, err)
	}
	mu.Lock()
	c2Closed := closed[2]
	mu.Unlock()
	if !c2Closed {
		t.Fatalf("expected expired conn #2 to be closed during rotation")
	}
	pool.Release(c3)
}

// Ported edge cases from livekit-agents tests/test_connection_pool.py.
func TestConnectionPoolUpstreamEdgeCases(t *testing.T) {
	t.Run("invalidate closes idle immediately and Close reaps never-returned retired conns once", func(t *testing.T) {
		var seq atomic.Int64
		var mu sync.Mutex
		closeCounts := map[int64]int{}

		pool, err := pipeline.NewConnectionPool(pipeline.ConnectionPoolConfig[int64]{
			Connect: func(_ context.Context) (int64, error) { return seq.Add(1), nil },
			Close: func(_ context.Context, id int64) error {
				mu.Lock()
				closeCounts[id]++
				mu.Unlock()
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewConnectionPool: %v", err)
		}

		// Two conns: c1 checked out, c2 idle.
		c1, _, _ := pool.Acquire(t.Context())
		c2, _, _ := pool.Acquire(t.Context())
		pool.Release(c2)

		pool.Invalidate()
		mu.Lock()
		c1Count, c2Count := closeCounts[c1], closeCounts[c2]
		mu.Unlock()
		if c2Count != 1 {
			t.Fatalf("idle conn #2 close count = %d, want 1", c2Count)
		}
		if c1Count != 0 {
			t.Fatalf("in-use conn #1 should not close on Invalidate, count = %d", c1Count)
		}

		// Close pool while retired c1 was never returned -> must close c1, and late Release must not double-close.
		_ = pool.Close(t.Context())
		pool.Release(c1)
		mu.Lock()
		finalC1Count := closeCounts[c1]
		mu.Unlock()
		if finalC1Count != 1 {
			t.Fatalf("retired conn #1 close count = %d, want exactly 1", finalC1Count)
		}
	})

	t.Run("invalidate during in-flight handshake discards stale conn and redials", func(t *testing.T) {
		var seq atomic.Int64
		var mu sync.Mutex
		closed := map[int64]bool{}
		firstDialStarted := make(chan struct{})
		releaseFirstDial := make(chan struct{})

		pool, err := pipeline.NewConnectionPool(pipeline.ConnectionPoolConfig[int64]{
			Connect: func(_ context.Context) (int64, error) {
				id := seq.Add(1)
				if id == 1 {
					close(firstDialStarted)
					<-releaseFirstDial
				}
				return id, nil
			},
			Close: func(_ context.Context, id int64) error {
				mu.Lock()
				closed[id] = true
				mu.Unlock()
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewConnectionPool: %v", err)
		}
		defer func() { _ = pool.Close(context.Background()) }()

		type result struct {
			id  int64
			err error
		}
		resCh := make(chan result, 1)
		go func() {
			id, _, err := pool.Acquire(t.Context())
			resCh <- result{id: id, err: err}
		}()

		<-firstDialStarted
		pool.Invalidate() // settings changed mid-handshake
		close(releaseFirstDial)

		res := <-resCh
		if res.err != nil || res.id != 2 {
			t.Fatalf("expected Acquire to discard stale #1 and return fresh #2, got id=%d err=%v", res.id, res.err)
		}
		mu.Lock()
		c1Closed := closed[1]
		mu.Unlock()
		if !c1Closed {
			t.Fatalf("expected stale in-flight conn #1 to be closed")
		}
		pool.Release(res.id)
	})

	t.Run("prewarm discards mid-handshake invalidation and retries after failure", func(t *testing.T) {
		var attempts atomic.Int32
		var mu sync.Mutex
		closed := map[int32]bool{}
		dial2Started := make(chan struct{})
		releaseDial2 := make(chan struct{})

		pool, err := pipeline.NewConnectionPool(pipeline.ConnectionPoolConfig[int32]{
			Connect: func(_ context.Context) (int32, error) {
				n := attempts.Add(1)
				if n == 1 {
					return 0, errors.New("transient dial failure")
				}
				if n == 2 {
					close(dial2Started)
					<-releaseDial2
				}
				return n, nil
			},
			Close: func(_ context.Context, id int32) error {
				mu.Lock()
				closed[id] = true
				mu.Unlock()
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewConnectionPool: %v", err)
		}
		defer func() { _ = pool.Close(context.Background()) }()

		// 1. First prewarm fails; second prewarm gets invalidated mid-handshake and discarded.
		if err := pool.Prewarm(t.Context()); err == nil {
			t.Fatalf("expected first Prewarm to fail")
		}
		done := make(chan error, 1)
		go func() { done <- pool.Prewarm(t.Context()) }()
		<-dial2Started
		pool.Invalidate()
		close(releaseDial2)
		if err := <-done; err != nil {
			t.Fatalf("second Prewarm err: %v", err)
		}
		mu.Lock()
		c2Closed := closed[2]
		mu.Unlock()
		if !c2Closed {
			t.Fatalf("expected prewarmed conn #2 invalidated mid-handshake to close")
		}

		// 2. Third prewarm succeeds and is reused on Acquire.
		if err := pool.Prewarm(t.Context()); err != nil {
			t.Fatalf("third Prewarm: %v", err)
		}
		c3, reused, err := pool.Acquire(t.Context())
		if err != nil || !reused || c3 != 3 {
			t.Fatalf("expected reused #3, got id=%d reused=%v err=%v", c3, reused, err)
		}
		pool.Discard(c3)
		mu.Lock()
		c3Closed := closed[3]
		mu.Unlock()
		if !c3Closed {
			t.Fatalf("expected Discard to close conn #3")
		}
	})

	t.Run("MarkRefreshedOnGet prevents rotation while active", func(t *testing.T) {
		var seq atomic.Int64
		now := time.Unix(2000, 0)
		pool, err := pipeline.NewConnectionPool(pipeline.ConnectionPoolConfig[int64]{
			MaxSessionDuration: 30 * time.Second,
			MarkRefreshedOnGet: true,
			Connect:            func(_ context.Context) (int64, error) { return seq.Add(1), nil },
			Now:                func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewConnectionPool: %v", err)
		}
		defer func() { _ = pool.Close(context.Background()) }()

		c1, _, _ := pool.Acquire(t.Context())
		pool.Release(c1)

		// Advance 20s (< 30s) and re-acquire: timestamp refreshes to t+20s.
		now = now.Add(20 * time.Second)
		c1Again, reused, _ := pool.Acquire(t.Context())
		if !reused || c1Again != c1 {
			t.Fatalf("expected reuse at +20s, got id=%d reused=%v", c1Again, reused)
		}
		pool.Release(c1Again)

		// Advance another 20s (total 40s since dial, but only 20s since refresh) -> still reused!
		now = now.Add(20 * time.Second)
		c1Third, reused, _ := pool.Acquire(t.Context())
		if !reused || c1Third != c1 {
			t.Fatalf("expected refreshed conn to stay alive at +40s, got id=%d reused=%v", c1Third, reused)
		}
		pool.Release(c1Third)
	})
}
