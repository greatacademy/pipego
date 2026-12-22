package pgmq

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/libs/bus"
)

// Record represents one message dequeued from a PostgreSQL PGMQ queue via pgmq.read.
type Record struct {
	MsgID      int64
	ReadCount  int
	EnqueuedAt time.Time
	VT         time.Time
	Payload    []byte
}

// Driver abstracts PostgreSQL PGMQ extension operations (pgmq.create, pgmq.send, pgmq.read, pgmq.archive).
type Driver interface {
	CreateQueue(ctx context.Context, queue string) error
	Send(ctx context.Context, queue string, payloadJSON []byte) (int64, error)
	Read(ctx context.Context, queue string, vtSeconds int, qty int) ([]Record, error)
	Archive(ctx context.Context, queue string, msgID int64) error
}

var validQueueName = regexp.MustCompile(`^[a-zA-Z0-9_]{1,48}$`)

func sanitizeQueue(name string) string {
	out := make([]byte, 0, len(name))
	for i := 0; i < len(name) && len(out) < 48; i++ {
		c := name[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_':
			out = append(out, c)
		default:
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return "pipego_default"
	}
	return string(out)
}

// SQLDB matches *sql.DB / *sql.Conn for zero-CGO standard database/sql PGMQ execution.
type SQLDB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQLDriver implements Driver against a live PostgreSQL database with the pgmq extension enabled.
type SQLDriver struct {
	db SQLDB
}

// NewSQLDriver wraps a *sql.DB (e.g. pgx stdlib) as a PGMQ Driver.
func NewSQLDriver(db SQLDB) *SQLDriver {
	return &SQLDriver{db: db}
}

// CreateQueue ensures queue exists in pgmq.
func (d *SQLDriver) CreateQueue(ctx context.Context, queue string) error {
	q := sanitizeQueue(queue)
	if !validQueueName.MatchString(q) {
		return fmt.Errorf("invalid pgmq queue name %q", queue)
	}
	_, err := d.db.ExecContext(ctx, `SELECT pgmq.create($1)`, q)
	return err
}

// Send enqueues payloadJSON into queue via pgmq.send.
func (d *SQLDriver) Send(ctx context.Context, queue string, payloadJSON []byte) (int64, error) {
	q := sanitizeQueue(queue)
	var id int64
	if err := d.db.QueryRowContext(ctx, `SELECT pgmq.send($1, $2::jsonb)`, q, string(payloadJSON)).Scan(&id); err != nil {
		return 0, fmt.Errorf("pgmq.send(%s): %w", q, err)
	}
	return id, nil
}

// Read polls up to qty messages from queue with visibility timeout vtSeconds via pgmq.read.
func (d *SQLDriver) Read(ctx context.Context, queue string, vtSeconds, qty int) ([]Record, error) {
	q := sanitizeQueue(queue)
	rows, err := d.db.QueryContext(ctx, `SELECT msg_id, read_ct, enqueued_at, vt, message::text FROM pgmq.read($1, $2, $3)`, q, vtSeconds, qty)
	if err != nil {
		return nil, fmt.Errorf("pgmq.read(%s): %w", q, err)
	}
	defer func() { _ = rows.Close() }()

	var out []Record
	for rows.Next() {
		var rec Record
		var msgText string
		if err := rows.Scan(&rec.MsgID, &rec.ReadCount, &rec.EnqueuedAt, &rec.VT, &msgText); err != nil {
			return nil, fmt.Errorf("pgmq.read scan: %w", err)
		}
		rec.Payload = []byte(msgText)
		out = append(out, rec)
	}
	return out, rows.Err()
}

// Archive archives a processed message via pgmq.archive.
func (d *SQLDriver) Archive(ctx context.Context, queue string, msgID int64) error {
	q := sanitizeQueue(queue)
	var archived bool
	if err := d.db.QueryRowContext(ctx, `SELECT pgmq.archive($1, $2)`, q, msgID).Scan(&archived); err != nil {
		return fmt.Errorf("pgmq.archive(%s, %d): %w", q, msgID, err)
	}
	return nil
}

type memMsg struct {
	rec      Record
	archived bool
}

// MemoryDriver is an in-memory PGMQ Driver honoring visibility timeouts (VT),
// read counters, and archive semantics for deterministic multi-worker tests and local development.
type MemoryDriver struct {
	mu     sync.Mutex
	nextID atomic.Int64
	queues map[string][]*memMsg
}

// NewMemoryDriver creates an in-memory PGMQ Driver.
func NewMemoryDriver() *MemoryDriver {
	return &MemoryDriver{
		queues: make(map[string][]*memMsg),
	}
}

// CreateQueue initializes queue if not already present.
func (m *MemoryDriver) CreateQueue(_ context.Context, queue string) error {
	q := sanitizeQueue(queue)
	m.mu.Lock()
	if _, ok := m.queues[q]; !ok {
		m.queues[q] = nil
	}
	m.mu.Unlock()
	return nil
}

// Send appends payloadJSON to queue.
func (m *MemoryDriver) Send(_ context.Context, queue string, payloadJSON []byte) (int64, error) {
	q := sanitizeQueue(queue)
	id := m.nextID.Add(1)
	now := time.Now().UTC()
	cp := append([]byte(nil), payloadJSON...)
	m.mu.Lock()
	m.queues[q] = append(m.queues[q], &memMsg{
		rec: Record{
			MsgID:      id,
			ReadCount:  0,
			EnqueuedAt: now,
			VT:         now,
			Payload:    cp,
		},
	})
	m.mu.Unlock()
	return id, nil
}

// Read claims up to qty visible messages and advances their visibility timeout by vtSeconds.
func (m *MemoryDriver) Read(_ context.Context, queue string, vtSeconds, qty int) ([]Record, error) {
	q := sanitizeQueue(queue)
	now := time.Now().UTC()
	vt := now.Add(time.Duration(vtSeconds) * time.Second)

	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.queues[q]
	var out []Record
	for _, item := range list {
		if len(out) >= qty {
			break
		}
		if item.archived || now.Before(item.rec.VT) {
			continue
		}
		item.rec.ReadCount++
		item.rec.VT = vt
		cp := item.rec
		cp.Payload = append([]byte(nil), item.rec.Payload...)
		out = append(out, cp)
	}
	return out, nil
}

// Archive marks msgID in queue as archived so it will not be redelivered.
func (m *MemoryDriver) Archive(_ context.Context, queue string, msgID int64) error {
	q := sanitizeQueue(queue)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, item := range m.queues[q] {
		if item.rec.MsgID == msgID {
			item.archived = true
			return nil
		}
	}
	return nil
}

type wireEnvelope struct {
	WireBase64 string `json:"wire_b64"`
}

// Config configures a PGMQ-backed Bus.
type Config struct {
	QueuePrefix       string
	PollInterval      time.Duration
	VisibilityTimeout int
	BatchSize         int
}

type subEntry struct {
	id      uint64
	name    string
	queue   string
	handler bus.Handler
}

// Bus implements bus.WorkerBus backed by PostgreSQL PGMQ queues.
// Each named subscriber gets a dedicated durable PGMQ queue (<prefix>_<subscriber>),
// and broadcasts fan out across all registered queues in the cluster registry.
type Bus struct {
	driver Driver
	cfg    Config

	mu          sync.Mutex
	subs        []subEntry
	knownQueues map[string]bool
	nextSub     uint64

	runCtx    context.Context
	runCancel context.CancelFunc
	wg        sync.WaitGroup
}

// New creates a PGMQ-backed WorkerBus using driver and cfg.
func New(driver Driver, cfg Config) *Bus {
	if cfg.QueuePrefix == "" {
		cfg.QueuePrefix = "pipego_bus"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 20 * time.Millisecond
	}
	if cfg.VisibilityTimeout <= 0 {
		cfg.VisibilityTimeout = 30
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 16
	}
	return &Bus{
		driver:      driver,
		cfg:         cfg,
		knownQueues: make(map[string]bool),
	}
}

func (b *Bus) queueFor(workerName string) string {
	return sanitizeQueue(b.cfg.QueuePrefix + "_" + workerName)
}

// RegisterPeerQueues pre-registers peer worker names so broadcast messages reach remote workers' queues.
func (b *Bus) RegisterPeerQueues(ctx context.Context, workerNames ...string) error {
	for _, name := range workerNames {
		q := b.queueFor(name)
		if err := b.driver.CreateQueue(ctx, q); err != nil {
			return err
		}
		b.mu.Lock()
		b.knownQueues[q] = true
		b.mu.Unlock()
	}
	return nil
}

// Start begins polling all subscribed PGMQ queues.
func (b *Bus) Start(ctx context.Context) error {
	b.mu.Lock()
	if b.runCancel != nil {
		b.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	b.runCtx = runCtx
	b.runCancel = cancel
	subs := append([]subEntry(nil), b.subs...)
	b.mu.Unlock()

	for _, s := range subs {
		if err := b.driver.CreateQueue(runCtx, s.queue); err != nil {
			cancel()
			return err
		}
	}
	b.wg.Add(1)
	go b.pollLoop(runCtx)
	return nil
}

// Stop halts the PGMQ polling goroutine and waits for clean shutdown.
func (b *Bus) Stop(_ context.Context) error {
	b.mu.Lock()
	cancel := b.runCancel
	b.runCancel = nil
	b.runCtx = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	b.wg.Wait()
	return nil
}

// Subscribe registers a subscriber on durable queue <prefix>_<name>.
func (b *Bus) Subscribe(name string, handler bus.Handler) func() {
	q := b.queueFor(name)
	b.mu.Lock()
	b.nextSub++
	id := b.nextSub
	entry := subEntry{id: id, name: name, queue: q, handler: handler}
	b.subs = append(b.subs, entry)
	b.knownQueues[q] = true
	rctx := b.runCtx
	b.mu.Unlock()

	if rctx != nil {
		_ = b.driver.CreateQueue(rctx, q)
	}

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

// Publish encodes msg via bus.EncodeMessage and enqueues it into the target queue (or all known queues on broadcast).
func (b *Bus) Publish(ctx context.Context, msg bus.Message) error {
	if msg.LocalOnly {
		return b.dispatchLocal(ctx, msg)
	}
	wire, err := bus.EncodeMessage(msg)
	if err != nil {
		return err
	}
	payloadJSON, err := json.Marshal(wireEnvelope{
		WireBase64: base64.StdEncoding.EncodeToString(wire),
	})
	if err != nil {
		return fmt.Errorf("marshal pgmq jsonb envelope: %w", err)
	}

	if msg.Target != "" {
		q := b.queueFor(msg.Target)
		if err := b.driver.CreateQueue(ctx, q); err != nil {
			return err
		}
		_, err := b.driver.Send(ctx, q, payloadJSON)
		return err
	}

	sourceQueue := ""
	if msg.Source != "" {
		sourceQueue = b.queueFor(msg.Source)
	}
	b.mu.Lock()
	targets := make([]string, 0, len(b.knownQueues))
	for q := range b.knownQueues {
		if q == sourceQueue {
			continue
		}
		targets = append(targets, q)
	}
	b.mu.Unlock()

	for _, q := range targets {
		if _, err := b.driver.Send(ctx, q, payloadJSON); err != nil {
			return err
		}
	}
	return nil
}

func (b *Bus) dispatchLocal(ctx context.Context, msg bus.Message) error {
	b.mu.Lock()
	subs := append([]subEntry(nil), b.subs...)
	b.mu.Unlock()
	for _, s := range subs {
		if msg.Target != "" && msg.Target != s.name {
			continue
		}
		if msg.Source != "" && msg.Source == s.name && msg.Target == "" {
			continue
		}
		_ = s.handler(ctx, msg)
	}
	return nil
}

func (b *Bus) pollLoop(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(b.cfg.PollInterval)
	defer ticker.Stop()

	for {
		b.pollOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (b *Bus) pollOnce(ctx context.Context) {
	b.mu.Lock()
	subs := append([]subEntry(nil), b.subs...)
	b.mu.Unlock()

	for _, s := range subs {
		if ctx.Err() != nil {
			return
		}
		recs, err := b.driver.Read(ctx, s.queue, b.cfg.VisibilityTimeout, b.cfg.BatchSize)
		if err != nil {
			continue
		}
		for _, rec := range recs {
			var env wireEnvelope
			if err := json.Unmarshal(rec.Payload, &env); err != nil {
				_ = b.driver.Archive(ctx, s.queue, rec.MsgID)
				continue
			}
			raw, err := base64.StdEncoding.DecodeString(env.WireBase64)
			if err != nil {
				_ = b.driver.Archive(ctx, s.queue, rec.MsgID)
				continue
			}
			msg, err := bus.DecodeMessage(raw)
			if err != nil {
				_ = b.driver.Archive(ctx, s.queue, rec.MsgID)
				continue
			}
			// If handler succeeds, archive immediately; if it returns error, leave unarchived for VT retry.
			if err := s.handler(ctx, msg); err == nil {
				_ = b.driver.Archive(ctx, s.queue, rec.MsgID)
			}
		}
	}
}
