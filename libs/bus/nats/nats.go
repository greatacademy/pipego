package nats

import (
	"context"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"

	"github.com/greatacademy/pipego/libs/bus"
)

// Config configures a NATS-backed distributed WorkerBus.
type Config struct {
	URL           string
	SubjectPrefix string
	Options       []nats.Option
}

// Bus implements bus.WorkerBus over NATS Core with hierarchical subject routing
// (`<prefix>.worker.<name>` and `<prefix>.broadcast`) and graceful K8s Drain.
type Bus struct {
	cfg Config

	mu   sync.Mutex
	conn *nats.Conn
	subs map[uint64]*natsSub
	next uint64
}

type natsSub struct {
	name       string
	queueGroup string
	handler    bus.Handler
	sub        *nats.Subscription
	bsub       *nats.Subscription
}

// New creates a NATS Bus. Call Start to connect.
func New(cfg Config) *Bus {
	if cfg.URL == "" {
		cfg.URL = nats.DefaultURL
	}
	if cfg.SubjectPrefix == "" {
		cfg.SubjectPrefix = "pipego.bus"
	}
	return &Bus{
		cfg:  cfg,
		subs: make(map[uint64]*natsSub),
	}
}

// SubjectFor returns the NATS subject used to deliver msg.
func (b *Bus) SubjectFor(msg bus.Message) string {
	if msg.Target != "" {
		return fmt.Sprintf("%s.worker.%s", b.cfg.SubjectPrefix, msg.Target)
	}
	return fmt.Sprintf("%s.broadcast", b.cfg.SubjectPrefix)
}

// Start connects to the NATS server and attaches any pre-registered subscriptions.
func (b *Bus) Start(_ context.Context) error {
	conn, err := nats.Connect(b.cfg.URL, b.cfg.Options...)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	b.mu.Lock()
	b.conn = conn
	for _, s := range b.subs {
		if err := b.attachLocked(s); err != nil {
			b.mu.Unlock()
			conn.Close()
			return err
		}
	}
	b.mu.Unlock()
	return nil
}

// Stop gracefully drains in-flight NATS subscriptions (ideal for K8s pod draining)
// and closes the connection.
func (b *Bus) Stop(_ context.Context) error {
	b.mu.Lock()
	conn := b.conn
	b.conn = nil
	b.mu.Unlock()
	if conn == nil {
		return nil
	}
	return conn.Drain()
}

// Publish serializes msg as Protobuf BusEnvelope and publishes it to the target or broadcast subject.
// LocalOnly messages bypass NATS and are dispatched in-process.
func (b *Bus) Publish(ctx context.Context, msg bus.Message) error {
	if msg.LocalOnly {
		b.dispatchLocal(ctx, msg)
		return nil
	}
	b.mu.Lock()
	conn := b.conn
	b.mu.Unlock()
	if conn == nil {
		return nats.ErrConnectionClosed
	}
	data, err := bus.EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("encode bus message: %w", err)
	}
	return conn.Publish(b.SubjectFor(msg), data)
}

// Subscribe subscribes worker name to both its targeted subject and the broadcast subject.
func (b *Bus) Subscribe(name string, handler bus.Handler) func() {
	return b.SubscribeQueue(name, "", handler)
}

// SubscribeQueue subscribes worker name to its targeted subject using a NATS
// Queue Group when queueGroup is non-empty, enabling load-balanced horizontal
// worker pools where only one healthy replica processes each incoming job.
func (b *Bus) SubscribeQueue(name, queueGroup string, handler bus.Handler) func() {
	b.mu.Lock()
	b.next++
	id := b.next
	ns := &natsSub{name: name, queueGroup: queueGroup, handler: handler}
	b.subs[id] = ns
	if b.conn != nil {
		_ = b.attachLocked(ns)
	}
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		s := b.subs[id]
		delete(b.subs, id)
		b.mu.Unlock()
		if s != nil {
			if s.sub != nil {
				_ = s.sub.Unsubscribe()
			}
			if s.bsub != nil {
				_ = s.bsub.Unsubscribe()
			}
		}
	}
}

func (b *Bus) attachLocked(ns *natsSub) error {
	deliver := func(m *nats.Msg) {
		msg, err := bus.DecodeMessageBounded(m.Data, bus.DefaultDecodeBudget())
		if err != nil {
			return
		}
		if msg.Source == ns.name && msg.Target == "" {
			return
		}
		_ = ns.handler(context.Background(), msg)
	}
	targetSubj := fmt.Sprintf("%s.worker.%s", b.cfg.SubjectPrefix, ns.name)
	var (
		sub *nats.Subscription
		err error
	)
	if ns.queueGroup != "" {
		sub, err = b.conn.QueueSubscribe(targetSubj, ns.queueGroup, deliver)
	} else {
		sub, err = b.conn.Subscribe(targetSubj, deliver)
	}
	if err != nil {
		return err
	}
	bsub, err := b.conn.Subscribe(fmt.Sprintf("%s.broadcast", b.cfg.SubjectPrefix), deliver)
	if err != nil {
		_ = sub.Unsubscribe()
		return err
	}
	ns.sub = sub
	ns.bsub = bsub
	return nil
}

func (b *Bus) dispatchLocal(ctx context.Context, msg bus.Message) {
	b.mu.Lock()
	subs := make([]*natsSub, 0, len(b.subs))
	for _, s := range b.subs {
		subs = append(subs, s)
	}
	b.mu.Unlock()
	for _, s := range subs {
		if msg.Target != "" && msg.Target != s.name {
			continue
		}
		if msg.Source == s.name && msg.Target == "" {
			continue
		}
		_ = s.handler(ctx, msg)
	}
}

var _ bus.WorkerBus = (*Bus)(nil)
