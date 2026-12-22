package llm

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// TTSCacheStore persists synthesized PCM16 audio keyed by canonical synthesis hash.
type TTSCacheStore interface {
	Get(key string) ([]byte, bool)
	Put(key string, pcm []byte)
}

// TTSCacheStats tracks hit/miss counts and cached PCM bytes served.
type TTSCacheStats struct {
	Hits        int64
	Misses      int64
	BytesServed int64
}

// TTSCacheMetrics provides atomic counters shared by cached TTS wrappers.
type TTSCacheMetrics struct {
	hits        atomic.Int64
	misses      atomic.Int64
	bytesServed atomic.Int64
}

// Snapshot returns a point-in-time copy of cache metrics.
func (m *TTSCacheMetrics) Snapshot() TTSCacheStats {
	if m == nil {
		return TTSCacheStats{}
	}
	return TTSCacheStats{
		Hits:        m.hits.Load(),
		Misses:      m.misses.Load(),
		BytesServed: m.bytesServed.Load(),
	}
}

// TTSCacheKey builds a deterministic SHA-256 cache key for a synthesis request,
// normalizing whitespace so minor spacing differences share cached audio.
func TTSCacheKey(voice, model string, sampleRate int, text string) string {
	norm := strings.Join(strings.Fields(strings.TrimSpace(text)), " ")
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%s", voice, model, sampleRate, norm)
	return hex.EncodeToString(h.Sum(nil))
}

// WrapSynthesizeWithCache wraps any SynthesizeFunc with transparent PCM caching.
// On a cache hit, cached PCM audio is streamed immediately in chunks without
// calling inner; on a miss, chunks emitted by inner are forwarded live and
// stored once synthesis completes cleanly.
func WrapSynthesizeWithCache(
	store TTSCacheStore,
	voice, model string,
	sampleRate int,
	inner SynthesizeFunc,
	metrics *TTSCacheMetrics,
) SynthesizeFunc {
	if store == nil || inner == nil {
		return inner
	}
	const chunkSize = 4096
	return func(ctx context.Context, text string, emitAudio func(pcm []byte) error) error {
		key := TTSCacheKey(voice, model, sampleRate, text)
		if cached, ok := store.Get(key); ok {
			if metrics != nil {
				metrics.hits.Add(1)
				metrics.bytesServed.Add(int64(len(cached)))
			}
			for off := 0; off < len(cached); off += chunkSize {
				if err := ctx.Err(); err != nil {
					return err
				}
				end := min(off+chunkSize, len(cached))
				if err := emitAudio(cached[off:end]); err != nil {
					return err
				}
			}
			return nil
		}

		if metrics != nil {
			metrics.misses.Add(1)
		}
		var captured []byte
		err := inner(ctx, text, func(pcm []byte) error {
			if len(pcm) > 0 {
				captured = append(captured, pcm...)
			}
			return emitAudio(pcm)
		})
		if err == nil && len(captured) > 0 {
			store.Put(key, captured)
		}
		return err
	}
}

// WithTTSCache enables transparent PCM audio caching on a BaseTTSService so
// repeated phrases replay with sub-millisecond TTFB and zero provider API calls.
func WithTTSCache(store TTSCacheStore, voice string, metrics *TTSCacheMetrics) BaseTTSOption {
	return func(s *BaseTTSService) {
		if store == nil {
			return
		}
		s.synth = WrapSynthesizeWithCache(store, voice, s.model, s.sampleRate, s.synth, metrics)
	}
}

// MemoryTTSCacheConfig configures an in-memory LRU+TTL TTSCacheStore.
type MemoryTTSCacheConfig struct {
	MaxEntries int
	MaxBytes   int64
	TTL        time.Duration
}

type memCacheEntry struct {
	key       string
	pcm       []byte
	expiresAt time.Time
}

// MemoryTTSCacheStore is a concurrency-safe bounded LRU+TTL in-memory TTSCacheStore.
type MemoryTTSCacheStore struct {
	cfg      MemoryTTSCacheConfig
	mu       sync.Mutex
	ll       *list.List
	items    map[string]*list.Element
	curBytes int64
}

// NewMemoryTTSCacheStore constructs a MemoryTTSCacheStore.
func NewMemoryTTSCacheStore(cfg MemoryTTSCacheConfig) *MemoryTTSCacheStore {
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = 512
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 64 * 1024 * 1024 // 64 MiB
	}
	return &MemoryTTSCacheStore{
		cfg:   cfg,
		ll:    list.New(),
		items: make(map[string]*list.Element),
	}
}

// Get retrieves cached PCM bytes if present and unexpired, promoting the entry in LRU order.
func (c *MemoryTTSCacheStore) Get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return nil, false
	}
	ent := elem.Value.(*memCacheEntry)
	if !ent.expiresAt.IsZero() && time.Now().After(ent.expiresAt) {
		c.removeElement(elem)
		return nil, false
	}
	c.ll.MoveToFront(elem)
	out := make([]byte, len(ent.pcm))
	copy(out, ent.pcm)
	return out, true
}

// Put stores a copy of pcm under key, evicting least-recently-used entries to stay within limits.
func (c *MemoryTTSCacheStore) Put(key string, pcm []byte) {
	if int64(len(pcm)) > c.cfg.MaxBytes {
		return
	}
	cp := make([]byte, len(pcm))
	copy(cp, pcm)

	var exp time.Time
	if c.cfg.TTL > 0 {
		exp = time.Now().Add(c.cfg.TTL)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*memCacheEntry)
		c.curBytes -= int64(len(ent.pcm))
		ent.pcm = cp
		ent.expiresAt = exp
		c.curBytes += int64(len(cp))
		c.ll.MoveToFront(elem)
	} else {
		ent := &memCacheEntry{key: key, pcm: cp, expiresAt: exp}
		elem := c.ll.PushFront(ent)
		c.items[key] = elem
		c.curBytes += int64(len(cp))
	}
	for (c.ll.Len() > c.cfg.MaxEntries || c.curBytes > c.cfg.MaxBytes) && c.ll.Len() > 0 {
		c.removeElement(c.ll.Back())
	}
}

// Len returns the number of entries currently cached.
func (c *MemoryTTSCacheStore) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

func (c *MemoryTTSCacheStore) removeElement(elem *list.Element) {
	ent := elem.Value.(*memCacheEntry)
	c.curBytes -= int64(len(ent.pcm))
	delete(c.items, ent.key)
	c.ll.Remove(elem)
}

// DiskTTSCacheStore persists synthesized PCM16 audio as atomic `.pcm` files under a directory.
type DiskTTSCacheStore struct {
	dir string
	mu  sync.Mutex
}

// NewDiskTTSCacheStore ensures dir exists and returns a DiskTTSCacheStore.
func NewDiskTTSCacheStore(dir string) (*DiskTTSCacheStore, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create tts cache dir %q: %w", dir, err)
	}
	return &DiskTTSCacheStore{dir: dir}, nil
}

// Get reads cached PCM bytes from disk if present.
func (d *DiskTTSCacheStore) Get(key string) ([]byte, bool) {
	data, err := os.ReadFile(d.pathFor(key))
	if err != nil {
		return nil, false
	}
	return data, true
}

// Put writes cached PCM bytes atomically via a temporary file rename.
func (d *DiskTTSCacheStore) Put(key string, pcm []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	dst := d.pathFor(key)
	tmp, err := os.CreateTemp(d.dir, ".tts-cache-*")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(pcm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
	}
}

func (d *DiskTTSCacheStore) pathFor(key string) string {
	// Key is hex-encoded SHA-256; sanitize defensively to prevent path traversal.
	clean := filepath.Base(key)
	return filepath.Join(d.dir, clean+".pcm")
}
