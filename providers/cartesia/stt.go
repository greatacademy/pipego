package cartesia

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

const (
	cartesiaSTTVersion      = "2026-03-01"
	cartesiaMaxKeyterms     = 100
	cartesiaMaxKeytermChars = 1200
)

// STTConfig configures a Cartesia real-time WebSocket STT processor.
type STTConfig struct {
	APIKey            string
	Model             string
	Language          string
	SampleRate        int
	Keyterms          []string
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
}

// STTService streams PCM16 InputAudioRawFrames to Cartesia's Ink WebSocket STT
// endpoint and emits InterimTranscriptionFrame and TranscriptionFrame downstream.
type STTService struct {
	*pipeline.BaseProcessor
	cfg        STTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewSTTService creates a Cartesia WebSocket STTService processor.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.Model == "" {
		cfg.Model = "ink-whisper"
	}
	if cfg.Language == "" {
		cfg.Language = "en"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.URL == "" {
		cfg.URL = buildCartesiaSTTURL("wss://api.cartesia.ai/stt/websocket", cfg)
	}
	s := &STTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("CartesiaSTTService", s.handleFrame)
	return s
}

// EndpointURL returns the resolved Cartesia STT WebSocket URL including query parameters.
func (s *STTService) EndpointURL() string {
	return s.cfg.URL
}

func cartesiaSupportsKeyterms(model string) bool {
	return strings.HasPrefix(model, "ink-2") || strings.HasPrefix(model, "ink-preview")
}

func prepareCartesiaKeyterms(terms []string) []string {
	var out []string
	totalChars := 0
	for _, raw := range terms {
		term := strings.TrimSpace(raw)
		if term == "" {
			continue
		}
		if len(out) >= cartesiaMaxKeyterms || totalChars+len(term) > cartesiaMaxKeytermChars {
			break
		}
		out = append(out, term)
		totalChars += len(term)
	}
	return out
}

func buildCartesiaSTTURL(base string, cfg STTConfig) string {
	params := [][2]string{
		{"model", cfg.Model},
		{"language", cfg.Language},
		{"encoding", "pcm_s16le"},
		{"sample_rate", strconv.Itoa(cfg.SampleRate)},
	}
	keyterms := prepareCartesiaKeyterms(cfg.Keyterms)
	if len(keyterms) > 0 {
		if cartesiaSupportsKeyterms(cfg.Model) {
			for _, term := range keyterms {
				params = append(params, [2]string{"keyterm", term})
			}
		} else {
			slog.Warn("cartesia stt keyterms ignored for unsupported model", "model", cfg.Model)
		}
	}
	// Cartesia expects spaces inside keyterms percent-encoded as %20 rather than '+'.
	var qb strings.Builder
	for i, kv := range params {
		if i > 0 {
			qb.WriteByte('&')
		}
		qb.WriteString(url.PathEscape(kv[0]))
		qb.WriteByte('=')
		qb.WriteString(url.PathEscape(kv[1]))
	}
	return base + "?" + qb.String()
}

func (s *STTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	hdr.Set("Cartesia-Version", cartesiaSTTVersion)
	if s.cfg.APIKey != "" {
		hdr.Set("X-API-Key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial cartesia stt: %w", err)
	}
	return conn, nil
}

// Start connects to Cartesia's streaming STT WebSocket endpoint.
func (s *STTService) Start(ctx context.Context) error {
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

// Stop sends the "done" finalization sentinel and closes the WebSocket connection.
func (s *STTService) Stop(ctx context.Context) error {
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
		_ = conn.Write(ctx, ws.MessageText, []byte("done"))
		_ = conn.Close(ws.StatusNormalClosure, "stop")
	}
	return s.BaseProcessor.Stop(ctx)
}

func (s *STTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	if af, ok := frame.(*frames.InputAudioRawFrame); ok && len(af.Audio) > 0 {
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Write(ctx, ws.MessageBinary, af.Audio)
		}
		return nil
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *STTService) keepaliveLoop(ctx context.Context) {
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

func (s *STTService) reconnect(ctx context.Context) *ws.Conn {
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
		backoff = min(2*time.Second, backoff*2)
	}
}

func (s *STTService) readLoop(ctx context.Context) {
	for {
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn == nil {
			return
		}
		_, data, err := conn.Read(ctx)
		if err != nil {
			if ctx.Err() != nil || s.reconnect(ctx) == nil {
				return
			}
			continue
		}
		var ev struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			IsFinal  bool   `json:"is_final"`
			Language string `json:"language"`
			Message  string `json:"message"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "transcript":
			if ev.Text == "" {
				continue
			}
			lang := ev.Language
			if lang == "" {
				lang = s.cfg.Language
			}
			if ev.IsFinal {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(ev.Text, "", lang), pipeline.Downstream)
			} else {
				_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(ev.Text, "", lang), pipeline.Downstream)
			}
		case "error":
			msg := ev.Message
			if msg == "" {
				msg = "cartesia stt error"
			}
			_ = s.PushError(ctx, msg, nil, false)
		}
	}
}
