package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/rtvi"
)

const rtviLabel = "rtvi-ai"

// RTVIConfig configures a pure-Go RTVIClient speaking the RTVI WebSocket protocol
// against PipeGo or Pipecat servers.
type RTVIConfig struct {
	Headers          http.Header
	HandshakeTimeout time.Duration
	OnBotReady       func(version string, data any)
	OnBotText        func(text string)
	OnBotTurnEnd     func()
	OnUserTranscript func(text string, final bool)
	OnBotAudio       func(pcm []byte)
	OnServerMessage  func(msg rtvi.Message)
	OnError          func(err error)
}

// RTVIClient is a thread-safe RTVI WebSocket client supporting client-ready
// handshake, text/audio streaming, correlated client-message RPCs, and graceful close.
type RTVIClient struct {
	conn *ws.Conn
	cfg  RTVIConfig

	cancel context.CancelFunc
	done   chan struct{}
	seq    atomic.Uint64

	mu         sync.Mutex
	botVersion string
	botReady   chan struct{}
	readyOnce  sync.Once
	pending    map[string]chan rtvi.Message
	closeOnce  sync.Once
}

// DialRTVI connects to wsURL, sends `client-ready`, and awaits `bot-ready`
// within HandshakeTimeout (default 5s).
func DialRTVI(ctx context.Context, wsURL string, cfg RTVIConfig) (*RTVIClient, error) {
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = 5 * time.Second
	}
	dialOpts := &ws.DialOptions{HTTPHeader: cfg.Headers}
	conn, _, err := ws.Dial(ctx, wsURL, dialOpts)
	if err != nil {
		return nil, fmt.Errorf("dial rtvi %q: %w", wsURL, err)
	}
	conn.SetReadLimit(4 << 20)

	readCtx, cancel := context.WithCancel(context.Background())
	c := &RTVIClient{
		conn:     conn,
		cfg:      cfg,
		cancel:   cancel,
		done:     make(chan struct{}),
		botReady: make(chan struct{}),
		pending:  make(map[string]chan rtvi.Message),
	}
	go c.readLoop(readCtx)

	readyID := c.nextID()
	if err := c.sendRaw(ctx, rtvi.Message{
		Label: rtviLabel,
		Type:  "client-ready",
		ID:    readyID,
		Data:  map[string]any{"version": "1.1.0", "about": map[string]any{"library": "pipego-client-go"}},
	}); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("send client-ready: %w", err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	defer waitCancel()
	select {
	case <-c.botReady:
		return c, nil
	case <-c.done:
		_ = c.Close()
		return nil, errors.New("rtvi connection closed before bot-ready")
	case <-waitCtx.Done():
		_ = c.Close()
		return nil, fmt.Errorf("waiting for bot-ready: %w", waitCtx.Err())
	}
}

func (c *RTVIClient) nextID() string {
	return strconv.FormatUint(c.seq.Add(1), 10)
}

// BotVersion returns the RTVI protocol version advertised by the server's bot-ready event.
func (c *RTVIClient) BotVersion() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.botVersion
}

// Done is closed when the underlying WebSocket read loop terminates.
func (c *RTVIClient) Done() <-chan struct{} { return c.done }

// SendText sends a user text utterance to the agent via RTVI `send-text`.
func (c *RTVIClient) SendText(ctx context.Context, text string) error {
	return c.sendRaw(ctx, rtvi.Message{
		Label: rtviLabel,
		Type:  "send-text",
		ID:    c.nextID(),
		Data:  map[string]any{"content": text},
	})
}

// SendAudio streams raw PCM16 audio bytes over the WebSocket binary channel.
func (c *RTVIClient) SendAudio(ctx context.Context, pcm []byte) error {
	return c.conn.Write(ctx, ws.MessageBinary, pcm)
}

// SendClientMessage sends a custom RTVI `client-message` and awaits the
// correlated `server-response` matching its request ID.
func (c *RTVIClient) SendClientMessage(ctx context.Context, msgType string, data any) (rtvi.Message, error) {
	id := c.nextID()
	ch := make(chan rtvi.Message, 1)

	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	err := c.sendRaw(ctx, rtvi.Message{
		Label: rtviLabel,
		Type:  "client-message",
		ID:    id,
		Data:  map[string]any{"t": msgType, "d": data},
	})
	if err != nil {
		return rtvi.Message{}, err
	}

	select {
	case resp := <-ch:
		return resp, nil
	case <-c.done:
		return rtvi.Message{}, errors.New("rtvi connection closed awaiting server-response")
	case <-ctx.Done():
		return rtvi.Message{}, ctx.Err()
	}
}

// Disconnect sends `disconnect-bot` and closes the WebSocket connection cleanly.
func (c *RTVIClient) Disconnect(ctx context.Context) error {
	_ = c.sendRaw(ctx, rtvi.Message{
		Label: rtviLabel,
		Type:  "disconnect-bot",
		ID:    c.nextID(),
	})
	return c.Close()
}

// Close closes the WebSocket connection and stops the background reader.
func (c *RTVIClient) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.cancel()
		err = c.conn.Close(ws.StatusNormalClosure, "client closed")
	})
	return err
}

func (c *RTVIClient) sendRaw(ctx context.Context, msg rtvi.Message) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return c.conn.Write(ctx, ws.MessageText, raw)
}

func (c *RTVIClient) readLoop(ctx context.Context) {
	defer close(c.done)
	for {
		typ, payload, err := c.conn.Read(ctx)
		if err != nil {
			if ctx.Err() == nil && c.cfg.OnError != nil {
				c.cfg.OnError(err)
			}
			return
		}
		if typ == ws.MessageBinary {
			if c.cfg.OnBotAudio != nil {
				cp := append([]byte(nil), payload...)
				c.cfg.OnBotAudio(cp)
			}
			continue
		}

		var msg rtvi.Message
		if err := json.Unmarshal(payload, &msg); err != nil {
			continue
		}
		c.dispatchMessage(msg)
	}
}

func (c *RTVIClient) dispatchMessage(msg rtvi.Message) {
	if msg.ID != "" && (msg.Type == "server-response" || msg.Type == "action-response" || msg.Type == "error-response") {
		c.mu.Lock()
		ch := c.pending[msg.ID]
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- msg:
			default:
			}
		}
	}

	switch msg.Type {
	case "bot-ready":
		ver := ""
		if m, ok := msg.Data.(map[string]any); ok {
			if v, ok := m["version"].(string); ok {
				ver = v
			}
		}
		c.mu.Lock()
		c.botVersion = ver
		c.mu.Unlock()
		c.readyOnce.Do(func() { close(c.botReady) })
		if c.cfg.OnBotReady != nil {
			c.cfg.OnBotReady(ver, msg.Data)
		}
	case "bot-llm-text", "bot-tts-text":
		if m, ok := msg.Data.(map[string]any); ok {
			if txt, ok := m["text"].(string); ok && c.cfg.OnBotText != nil {
				c.cfg.OnBotText(txt)
			}
		}
	case "bot-llm-stopped", "bot-stopped-speaking":
		if c.cfg.OnBotTurnEnd != nil {
			c.cfg.OnBotTurnEnd()
		}
	case "user-transcription":
		if m, ok := msg.Data.(map[string]any); ok && c.cfg.OnUserTranscript != nil {
			txt, _ := m["text"].(string)
			final, _ := m["final"].(bool)
			c.cfg.OnUserTranscript(txt, final)
		}
	default:
		if c.cfg.OnServerMessage != nil {
			c.cfg.OnServerMessage(msg)
		}
	}
}
