package valkey

import (
	"context"
	"errors"
	"fmt"
	"sync"

	vk "github.com/valkey-io/valkey-go"

	"github.com/greatacademy/pipego/libs/bus"
)

// Config configures a Valkey-backed distributed WorkerBus.
type Config struct {
	InitAddress   []string
	ChannelPrefix string
	Password      string
}

// Bus implements bus.WorkerBus over Valkey/Redis Pub/Sub.
type Bus struct {
	cfg Config

	mu     sync.Mutex
	client vk.Client
	cancel context.CancelFunc
	subs   map[uint64]*vkSub
	next   uint64
}

type vkSub struct {
	name    string
	handler bus.Handler
}

// New creates a Valkey Bus.
func New(cfg Config) *Bus {
	if len(cfg.InitAddress) == 0 {
		cfg.InitAddress = []string{"127.0.0.1:6379"}
	}
	if cfg.ChannelPrefix == "" {
		cfg.ChannelPrefix = "pipego:bus"
	}
	return &Bus{
		cfg:  cfg,
		subs: make(map[uint64]*vkSub),
	}
}

// ChannelFor returns the Valkey Pub/Sub channel for msg.
func (b *Bus) ChannelFor(msg bus.Message) string {
	if msg.Target != "" {
		return fmt.Sprintf("%s:worker:%s", b.cfg.ChannelPrefix, msg.Target)
	}
	return fmt.Sprintf("%s:broadcast", b.cfg.ChannelPrefix)
}

// Start connects to Valkey and begins listening on the broadcast channel.
func (b *Bus) Start(ctx context.Context) error {
	client, err := vk.NewClient(vk.ClientOption{
		InitAddress: b.cfg.InitAddress,
		Password:    b.cfg.Password,
	})
	if err != nil {
		return fmt.Errorf("connect valkey: %w", err)
	}
	rctx, cancel := context.WithCancel(ctx)
	b.mu.Lock()
	b.client = client
	b.cancel = cancel
	b.mu.Unlock()

	go func() {
		ch := fmt.Sprintf("%s:broadcast", b.cfg.ChannelPrefix)
		_ = client.Receive(rctx, client.B().Subscribe().Channel(ch).Build(), func(msg vk.PubSubMessage) {
			if bm, err := bus.DecodeMessage([]byte(msg.Message)); err == nil {
				b.dispatchLocal(rctx, bm)
			}
		})
	}()
	return nil
}

// Stop closes the Valkey client and cancels active subscriptions.
func (b *Bus) Stop(_ context.Context) error {
	b.mu.Lock()
	cancel := b.cancel
	client := b.client
	b.cancel = nil
	b.client = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if client != nil {
		client.Close()
	}
	return nil
}

// Publish serializes msg as Protobuf BusEnvelope and publishes it to Valkey (or locally if LocalOnly is true).
func (b *Bus) Publish(ctx context.Context, msg bus.Message) error {
	if msg.LocalOnly {
		b.dispatchLocal(ctx, msg)
		return nil
	}
	b.mu.Lock()
	client := b.client
	b.mu.Unlock()
	if client == nil {
		return errors.New("valkey bus not started")
	}
	data, err := bus.EncodeMessage(msg)
	if err != nil {
		return err
	}
	cmd := client.B().Publish().Channel(b.ChannelFor(msg)).Message(string(data)).Build()
	return client.Do(ctx, cmd).Error()
}

// Subscribe registers a local handler for worker name.
func (b *Bus) Subscribe(name string, handler bus.Handler) func() {
	b.mu.Lock()
	b.next++
	id := b.next
	b.subs[id] = &vkSub{name: name, handler: handler}
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		delete(b.subs, id)
		b.mu.Unlock()
	}
}

func (b *Bus) dispatchLocal(ctx context.Context, msg bus.Message) {
	b.mu.Lock()
	subs := make([]*vkSub, 0, len(b.subs))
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
