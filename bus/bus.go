package bus

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

var nextMsgID atomic.Uint64

// Priority distinguishes high-priority system bus messages from normal data messages.
type Priority int

const (
	// PriorityNormal is used for data frames and job payloads.
	PriorityNormal Priority = iota
	// PrioritySystem is used for worker lifecycle, readiness, and cancellation messages.
	PrioritySystem
)

// Kind identifies the category of a BusMessage.
type Kind string

const (
	// KindFrame carries a pipeline frame between bridged workers.
	KindFrame Kind = "frame"
	// KindWorkerReady announces that a worker is active and accepting work.
	KindWorkerReady Kind = "worker.ready"
	// KindWorkerStopped announces that a worker has stopped.
	KindWorkerStopped Kind = "worker.stopped"
	// KindJobRequest dispatches a job invocation to a target worker.
	KindJobRequest Kind = "job.request"
	// KindJobUpdate streams an intermediate status update for a running job.
	KindJobUpdate Kind = "job.update"
	// KindJobResult delivers the final outcome of a job.
	KindJobResult Kind = "job.result"
	// KindJobCancel cancels an in-flight job on a target worker.
	KindJobCancel Kind = "job.cancel"
)

// Message is the envelope transmitted across a WorkerBus.
type Message struct {
	ID        uint64
	Kind      Kind
	Priority  Priority
	Source    string
	Target    string // empty means broadcast to all subscribers
	JobID     string
	JobName   string
	Attempt   int64 // monotonic cross-node attempt fence for job retries
	LocalOnly bool
	Timestamp time.Time
	Payload   any
}

// NewMessage constructs a Message with a fresh ID and UTC timestamp.
func NewMessage(kind Kind, source, target string, payload any) Message {
	prio := PriorityNormal
	switch kind {
	case KindWorkerReady, KindWorkerStopped, KindJobCancel:
		prio = PrioritySystem
	case KindFrame, KindJobRequest, KindJobUpdate, KindJobResult,
		KindUIEvent, KindUIStateUpdate, KindUIAction, KindUIToast:
		prio = PriorityNormal
	}
	return Message{
		ID:        nextMsgID.Add(1),
		Kind:      kind,
		Priority:  prio,
		Source:    source,
		Target:    target,
		Timestamp: time.Now().UTC(),
		Payload:   payload,
	}
}

// Handler receives messages delivered by a WorkerBus.
type Handler func(ctx context.Context, msg Message) error

// WorkerBus is the pub/sub transport connecting cooperating workers.
type WorkerBus interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Publish(ctx context.Context, msg Message) error
	Subscribe(name string, handler Handler) (unsubscribe func())
}

type subscriber struct {
	id      uint64
	name    string
	handler Handler
}

// AsyncQueueBus is the default in-process WorkerBus backed by priority queues.
type AsyncQueueBus struct {
	mu      sync.Mutex
	subs    []subscriber
	nextSub uint64

	qMu      sync.Mutex
	sysQ     []Message
	normQ    []Message
	notifyCh chan struct{}
	closed   bool

	runCancel context.CancelFunc
	done      chan struct{}
}

// NewAsyncQueueBus creates an in-process AsyncQueueBus.
func NewAsyncQueueBus() *AsyncQueueBus {
	return &AsyncQueueBus{
		notifyCh: make(chan struct{}, 1),
	}
}

// Start launches the bus dispatch loop.
func (b *AsyncQueueBus) Start(ctx context.Context) error {
	b.mu.Lock()
	if b.done != nil {
		b.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	b.runCancel = cancel
	b.done = done
	b.mu.Unlock()

	b.qMu.Lock()
	b.closed = false
	b.qMu.Unlock()

	go b.loop(runCtx, done)
	return nil
}

// Stop terminates the dispatch loop and waits for it to exit.
func (b *AsyncQueueBus) Stop(_ context.Context) error {
	b.mu.Lock()
	cancel := b.runCancel
	done := b.done
	b.runCancel = nil
	b.done = nil
	b.mu.Unlock()

	b.qMu.Lock()
	b.closed = true
	b.qMu.Unlock()
	b.signal()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	return nil
}

// Subscribe registers a named subscriber and returns an unsubscribe function.
func (b *AsyncQueueBus) Subscribe(name string, handler Handler) func() {
	b.mu.Lock()
	b.nextSub++
	id := b.nextSub
	b.subs = append(b.subs, subscriber{id: id, name: name, handler: handler})
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for i, s := range b.subs {
			if s.id == id {
				b.subs = append(b.subs[:i], b.subs[i+1:]...)
				return
			}
		}
	}
}

// Publish enqueues msg for delivery to matching subscribers.
func (b *AsyncQueueBus) Publish(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.qMu.Lock()
	if b.closed {
		b.qMu.Unlock()
		return context.Canceled
	}
	if msg.Priority == PrioritySystem {
		b.sysQ = append(b.sysQ, msg)
	} else {
		b.normQ = append(b.normQ, msg)
	}
	b.qMu.Unlock()
	b.signal()
	return nil
}

func (b *AsyncQueueBus) signal() {
	select {
	case b.notifyCh <- struct{}{}:
	default:
	}
}

func (b *AsyncQueueBus) pop() (Message, bool) {
	b.qMu.Lock()
	defer b.qMu.Unlock()
	if len(b.sysQ) > 0 {
		m := b.sysQ[0]
		b.sysQ = b.sysQ[1:]
		return m, true
	}
	if len(b.normQ) > 0 {
		m := b.normQ[0]
		b.normQ = b.normQ[1:]
		return m, true
	}
	return Message{}, false
}

func (b *AsyncQueueBus) loop(ctx context.Context, done chan struct{}) {
	defer close(done)

	for {
		msg, ok := b.pop()
		if ok {
			b.dispatch(ctx, msg)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-b.notifyCh:
		}
	}
}

func (b *AsyncQueueBus) dispatch(ctx context.Context, msg Message) {
	b.mu.Lock()
	subs := append([]subscriber(nil), b.subs...)
	b.mu.Unlock()

	for _, s := range subs {
		if msg.Target != "" && msg.Target != s.name {
			continue
		}
		if msg.Source != "" && msg.Source == s.name && msg.Target == "" {
			// Avoid echoing broadcasts back to the publisher.
			continue
		}
		_ = s.handler(ctx, msg)
	}
}
