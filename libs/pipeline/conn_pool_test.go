package pipeline_test

import (
	"context"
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

	// 2. Invalidate while c1 is checked out -> c1 closes automatically on Release.
	pool.Invalidate()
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
