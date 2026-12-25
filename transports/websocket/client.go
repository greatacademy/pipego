package websocket

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// ClientConfig configures an outbound WebSocket ClientTransport with automatic
// exponential-backoff reconnection.
type ClientConfig struct {
	URL              string
	Headers          http.Header
	Serializer       FrameSerializer
	ReconnectBackoff time.Duration
	MaxBackoff       time.Duration
	StopThreshold    time.Duration
}

// ClientTransport dials a remote WebSocket server and bridges it to Input/Output
// pipeline processors, reconnecting automatically on transient drops.
type ClientTransport struct {
	cfg        ClientConfig
	serializer FrameSerializer

	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc

	input  *clientInputProcessor
	output *clientOutputProcessor
}

type clientInputProcessor struct {
	*pipeline.BaseProcessor
	tr *ClientTransport
}

type clientOutputProcessor struct {
	*pipeline.BaseProcessor
	tr     *ClientTransport
	speech *botSpeechTracker
}

// NewClientTransport creates an outbound WebSocket ClientTransport.
func NewClientTransport(cfg ClientConfig) *ClientTransport {
	if cfg.Serializer == nil {
		cfg.Serializer = JSONSerializer{SampleRate: 16000}
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 50 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 2 * time.Second
	}
	ct := &ClientTransport{
		cfg:        cfg,
		serializer: cfg.Serializer,
	}
	ct.input = &clientInputProcessor{tr: ct}
	ct.input.BaseProcessor = pipeline.NewBaseProcessor("WebSocketClientInput", ct.input.handleFrame)
	ct.output = &clientOutputProcessor{tr: ct}
	ct.output.BaseProcessor = pipeline.NewBaseProcessor("WebSocketClientOutput", ct.output.handleFrame)
	ct.output.speech = newBotSpeechTracker(cfg.StopThreshold, func(ctx context.Context, f frames.Frame) {
		_ = ct.output.PushFrame(ctx, f, pipeline.Upstream)
		_ = ct.output.PushFrame(ctx, f, pipeline.Downstream)
	})
	return ct
}

// IsBotSpeaking reports whether outbound audio is currently considered playing on the remote peer.
func (c *ClientTransport) IsBotSpeaking() bool {
	return c.output.speech.isSpeaking()
}

// Input returns the inbound pipeline processor.
func (c *ClientTransport) Input() pipeline.Processor { return c.input }

// Output returns the outbound pipeline processor.
func (c *ClientTransport) Output() pipeline.Processor { return c.output }

func (c *ClientTransport) dial(ctx context.Context) (*ws.Conn, error) {
	conn, _, err := ws.Dial(ctx, c.cfg.URL, &ws.DialOptions{HTTPHeader: c.cfg.Headers})
	if err != nil {
		return nil, fmt.Errorf("dial websocket client: %w", err)
	}
	return conn, nil
}

func (p *clientInputProcessor) Start(ctx context.Context) error {
	conn, err := p.tr.dial(ctx)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	p.tr.mu.Lock()
	p.tr.conn = conn
	p.tr.readCancel = cancel
	p.tr.mu.Unlock()

	if err := p.BaseProcessor.Start(ctx); err != nil {
		cancel()
		_ = conn.Close(ws.StatusNormalClosure, "start failed")
		return err
	}
	p.Go(func() { p.tr.readLoop(rctx) })
	return nil
}

func (p *clientInputProcessor) Stop(ctx context.Context) error {
	p.tr.mu.Lock()
	cancel := p.tr.readCancel
	conn := p.tr.conn
	p.tr.readCancel = nil
	p.tr.conn = nil
	p.tr.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close(ws.StatusNormalClosure, "stop")
	}
	return p.BaseProcessor.Stop(ctx)
}

func (p *clientInputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return p.PushFrame(ctx, frame, dir)
}

func (p *clientOutputProcessor) Stop(ctx context.Context) error {
	p.speech.stopSpeaking(ctx, true)
	return p.BaseProcessor.Stop(ctx)
}

func (p *clientOutputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		switch frame.(type) {
		case *frames.InterruptionFrame, *frames.EndFrame:
			p.speech.stopSpeaking(ctx, false)
			return p.PushFrame(ctx, frame, dir)
		}
		payload, isBin, ok, err := p.tr.serializer.Serialize(frame)
		if err != nil {
			return err
		}
		if ok {
			if numBytes, sr, ch, isAudio := audioFrameMeta(frame); isAudio {
				p.speech.onAudio(ctx, numBytes, sr, ch)
			}
			p.tr.mu.Lock()
			conn := p.tr.conn
			p.tr.mu.Unlock()
			if conn != nil {
				msgType := ws.MessageText
				if isBin {
					msgType = ws.MessageBinary
				}
				_ = conn.Write(ctx, msgType, payload)
			}
		}
	}
	return p.PushFrame(ctx, frame, dir)
}

func (c *ClientTransport) readLoop(ctx context.Context) {
	for {
		c.mu.Lock()
		conn := c.conn
		c.mu.Unlock()
		if conn == nil {
			return
		}
		typ, data, err := conn.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if c.reconnect(ctx) == nil {
				return
			}
			continue
		}
		f, err := c.serializer.Deserialize(data, typ == ws.MessageBinary)
		if err == nil && f != nil {
			_ = c.input.PushFrame(ctx, f, pipeline.Downstream)
		}
	}
}

func (c *ClientTransport) reconnect(ctx context.Context) *ws.Conn {
	backoff := c.cfg.ReconnectBackoff
	for {
		if ctx.Err() != nil {
			return nil
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		conn, err := c.dial(ctx)
		if err == nil {
			c.mu.Lock()
			old := c.conn
			c.conn = conn
			c.mu.Unlock()
			if old != nil {
				_ = old.Close(ws.StatusNormalClosure, "reconnected")
			}
			return conn
		}
		backoff *= 2
		if backoff > c.cfg.MaxBackoff {
			backoff = c.cfg.MaxBackoff
		}
	}
}
