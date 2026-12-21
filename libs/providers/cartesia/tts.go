package cartesia

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures a Cartesia WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey            string
	ModelID           string
	VoiceID           string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
}

// TTSService streams text to Cartesia over WebSocket and emits TTSAudioRawFrames,
// supporting context cancellation on InterruptionFrame, keepalive pings, and
// exponential-backoff WebSocket reconnection.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg        TTSConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
	contextID  string
	ctxSeq     atomic.Uint64
}

// NewTTSService creates a Cartesia TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.ModelID == "" {
		cfg.ModelID = "sonic-2"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.URL == "" {
		cfg.URL = "wss://api.cartesia.ai/tts/websocket?cartesia_version=2025-04-16"
	}
	s := &TTSService{cfg: cfg, contextID: "ctx-1"}
	s.ctxSeq.Store(1)
	s.BaseProcessor = pipeline.NewBaseProcessor("CartesiaTTSService", s.handleFrame)
	return s
}

func (s *TTSService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("X-API-Key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial cartesia tts: %w", err)
	}
	return conn, nil
}

// Start connects to Cartesia's WebSocket endpoint.
func (s *TTSService) Start(ctx context.Context) error {
	conn, err := s.dial(ctx)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.conn = conn
	s.readCancel = cancel
	s.mu.Unlock()

	if err := s.BaseProcessor.Start(ctx); err != nil {
		cancel()
		_ = conn.Close(ws.StatusNormalClosure, "start failed")
		return err
	}
	s.Go(func() { s.readLoop(rctx) })
	s.Go(func() { s.keepaliveLoop(rctx) })
	return nil
}

// Stop closes the WebSocket connection.
func (s *TTSService) Stop(ctx context.Context) error {
	s.mu.Lock()
	cancel := s.readCancel
	conn := s.conn
	s.readCancel = nil
	s.conn = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close(ws.StatusNormalClosure, "stop")
	}
	return s.BaseProcessor.Stop(ctx)
}

func (s *TTSService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	if _, ok := frame.(*frames.InterruptionFrame); ok {
		s.mu.Lock()
		conn := s.conn
		oldCtx := s.contextID
		s.contextID = fmt.Sprintf("ctx-%d", s.ctxSeq.Add(1))
		s.mu.Unlock()
		if conn != nil && oldCtx != "" {
			cancelMsg, _ := json.Marshal(map[string]any{
				"context_id": oldCtx,
				"cancel":     true,
			})
			_ = conn.Write(ctx, ws.MessageText, cancelMsg)
		}
		return s.PushFrame(ctx, frame, dir)
	}

	var text string
	switch f := frame.(type) {
	case *frames.TTSSpeakFrame:
		text = f.Text
	case *frames.LLMTextFrame:
		if !f.SkipTTS {
			text = f.Text
		}
	default:
		return s.PushFrame(ctx, frame, dir)
	}
	if strings.TrimSpace(text) == "" {
		return nil
	}

	s.mu.Lock()
	conn := s.conn
	ctxID := s.contextID
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	req, err := json.Marshal(map[string]any{
		"context_id": ctxID,
		"model_id":   s.cfg.ModelID,
		"transcript": text,
		"voice":      map[string]string{"mode": "id", "id": s.cfg.VoiceID},
		"output_format": map[string]any{
			"container":   "raw",
			"encoding":    "pcm_s16le",
			"sample_rate": s.cfg.SampleRate,
		},
	})
	if err != nil {
		return err
	}
	_ = conn.Write(ctx, ws.MessageText, req)
	return nil
}

func (s *TTSService) keepaliveLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.KeepaliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			if conn != nil {
				_ = conn.Ping(ctx)
			}
		}
	}
}

func (s *TTSService) reconnect(ctx context.Context) *ws.Conn {
	backoff := s.cfg.ReconnectBackoff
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
		conn, err := s.dial(ctx)
		if err == nil {
			s.mu.Lock()
			old := s.conn
			s.conn = conn
			s.mu.Unlock()
			if old != nil {
				_ = old.Close(ws.StatusNormalClosure, "reconnected")
			}
			return conn
		}
		backoff *= 2
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
	}
}

func (s *TTSService) readLoop(ctx context.Context) {
	for {
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn == nil {
			return
		}
		_, data, err := conn.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if s.reconnect(ctx) == nil {
				return
			}
			continue
		}
		var ev struct {
			Type      string `json:"type"`
			ContextID string `json:"context_id"`
			Data      string `json:"data"`
			Done      bool   `json:"done"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		s.mu.Lock()
		curCtx := s.contextID
		s.mu.Unlock()
		if ev.ContextID != "" && ev.ContextID != curCtx {
			continue // drop stale chunks from cancelled context
		}
		if ev.Type == "chunk" && ev.Data != "" {
			if pcm, err := base64.StdEncoding.DecodeString(ev.Data); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
		if ev.Done || ev.Type == "done" {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(ev.ContextID), pipeline.Downstream)
		}
	}
}
