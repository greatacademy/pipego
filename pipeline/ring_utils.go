package pipeline

import "sync"

// BoundedSet is a thread-safe fixed-capacity deduplication set that evicts the
// oldest key in FIFO ring order once capacity is reached, preventing unbounded
// memory growth in long-running observers and session trackers.
type BoundedSet[K comparable] struct {
	mu    sync.Mutex
	cap   int
	ring  []K
	head  int
	count int
	items map[K]struct{}
}

// NewBoundedSet creates a BoundedSet holding at most capacity unique keys.
func NewBoundedSet[K comparable](capacity int) *BoundedSet[K] {
	if capacity <= 0 {
		capacity = 4096
	}
	return &BoundedSet[K]{
		cap:   capacity,
		ring:  make([]K, capacity),
		items: make(map[K]struct{}, min(capacity, 256)),
	}
}

// Add inserts key into the set and returns true if key was newly inserted, or
// false if key was already present.
func (s *BoundedSet[K]) Add(key K) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[key]; exists {
		return false
	}
	if s.count == s.cap {
		evict := s.ring[s.head]
		delete(s.items, evict)
	} else {
		s.count++
	}
	s.ring[s.head] = key
	s.head = (s.head + 1) % s.cap
	s.items[key] = struct{}{}
	return true
}

// Contains reports whether key is currently present in the set.
func (s *BoundedSet[K]) Contains(key K) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.items[key]
	return ok
}

// Len returns the current number of tracked keys.
func (s *BoundedSet[K]) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// Reset clears all tracked keys.
func (s *BoundedSet[K]) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.items)
	var zero K
	for i := range s.ring {
		s.ring[i] = zero
	}
	s.head = 0
	s.count = 0
}

// OpsQueueConfig configures a TypedOpsQueue.
type OpsQueueConfig struct {
	InitialCap  int
	FlushOnStop bool
}

type typedOp[T any] struct {
	fn  func(T)
	arg T
}

// TypedOpsQueue executes enqueued operations strictly in FIFO order on a single
// worker goroutine backed by a growable ring buffer and coalesced wake channel
// (inspired by LiveKit's TypedOpsQueue).
type TypedOpsQueue[T any] struct {
	cfg OpsQueueConfig

	mu      sync.Mutex
	buf     []typedOp[T]
	head    int
	tail    int
	count   int
	wake    chan struct{}
	done    chan struct{}
	started bool
	stopped bool
}

// NewTypedOpsQueue creates a TypedOpsQueue. Call Start to launch its consumer goroutine.
func NewTypedOpsQueue[T any](cfg OpsQueueConfig) *TypedOpsQueue[T] {
	initial := cfg.InitialCap
	if initial < 8 {
		initial = 16
	}
	return &TypedOpsQueue[T]{
		cfg:  cfg,
		buf:  make([]typedOp[T], initial),
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
}

// Start launches the single FIFO worker goroutine. Calling Start more than once is a no-op.
func (q *TypedOpsQueue[T]) Start() {
	q.mu.Lock()
	if q.started || q.stopped {
		q.mu.Unlock()
		return
	}
	q.started = true
	q.mu.Unlock()
	go q.run()
}

// Stop signals the queue to stop accepting operations and returns a channel closed
// once the worker goroutine exits (after draining pending ops if FlushOnStop is true).
func (q *TypedOpsQueue[T]) Stop() <-chan struct{} {
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return q.done
	}
	q.stopped = true
	wasStarted := q.started
	close(q.wake)
	q.mu.Unlock()
	if !wasStarted {
		close(q.done)
	}
	return q.done
}

// Enqueue appends fn(arg) to the FIFO ring buffer. Returns false if the queue is stopped.
func (q *TypedOpsQueue[T]) Enqueue(fn func(T), arg T) bool {
	if fn == nil {
		return false
	}
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return false
	}
	if q.count == len(q.buf) {
		q.growLocked()
	}
	q.buf[q.tail] = typedOp[T]{fn: fn, arg: arg}
	q.tail = (q.tail + 1) % len(q.buf)
	q.count++
	select {
	case q.wake <- struct{}{}:
	default:
	}
	q.mu.Unlock()
	return true
}

func (q *TypedOpsQueue[T]) growLocked() {
	next := make([]typedOp[T], len(q.buf)*2)
	for i := range q.count {
		next[i] = q.buf[(q.head+i)%len(q.buf)]
	}
	q.buf = next
	q.head = 0
	q.tail = q.count
}

func (q *TypedOpsQueue[T]) pop() (typedOp[T], bool, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.count == 0 {
		return typedOp[T]{}, false, q.stopped
	}
	if q.stopped && !q.cfg.FlushOnStop {
		q.count = 0
		return typedOp[T]{}, false, true
	}
	op := q.buf[q.head]
	var zero typedOp[T]
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.count--
	return op, true, q.stopped
}

func (q *TypedOpsQueue[T]) run() {
	defer close(q.done)
	for {
		op, ok, stopped := q.pop()
		if ok {
			op.fn(op.arg)
			continue
		}
		if stopped {
			return
		}
		if _, open := <-q.wake; !open {
			if !q.cfg.FlushOnStop {
				return
			}
		}
	}
}
