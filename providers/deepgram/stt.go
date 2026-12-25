package deepgram

import (
	"context"
	"encoding/json"
	"fmt"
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

// STTConfig configures a Deepgram streaming WebSocket STT processor.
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

// STTService streams InputAudioRawFrames to Deepgram over WebSocket and emits
// InterimTranscriptionFrame and TranscriptionFrame downstream, with automatic
// WebSocket keepalive and exponential-backoff reconnection.
type STTService struct {
	*pipeline.BaseProcessor
	cfg        STTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewSTTService creates a Deepgram STTService processor.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.Model == "" {
		cfg.Model = "nova-3"
	}
	if cfg.Language == "" {
		cfg.Language = "en"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 5 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.URL == "" {
		cfg.URL = buildSTTURL("wss://api.deepgram.com/v1/listen", cfg)
	}
	s := &STTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("DeepgramSTTService", s.handleFrame)
	return s
}

// EndpointURL returns the resolved Deepgram WebSocket URL including query parameters.
func (s *STTService) EndpointURL() string {
	return s.cfg.URL
}

func buildSTTURL(base string, cfg STTConfig) string {
	q := url.Values{}
	q.Set("model", cfg.Model)
	q.Set("language", cfg.Language)
	q.Set("encoding", "linear16")
	q.Set("sample_rate", strconv.Itoa(cfg.SampleRate))
	q.Set("interim_results", "true")
	for _, term := range cfg.Keyterms {
		if trimmed := strings.TrimSpace(term); trimmed != "" {
			q.Add("keyterm", trimmed)
		}
	}
	return base + "?" + q.Encode()
}

func (s *STTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Token "+s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial deepgram stt: %w", err)
	}
	return conn, nil
}

// Start connects to Deepgram's streaming WebSocket endpoint.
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

// Stop closes the Deepgram WebSocket connection.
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
	payload := []byte(`{"type":"KeepAlive"}`)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			if conn != nil {
				_ = conn.Write(ctx, ws.MessageText, payload)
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
		backoff *= 2
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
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
			if ctx.Err() != nil {
				return
			}
			if s.reconnect(ctx) == nil {
				return
			}
			continue
		}
		var resp struct {
			IsFinal bool `json:"is_final"`
			Channel struct {
				Alternatives []struct {
					Transcript string `json:"transcript"`
				} `json:"alternatives"`
			} `json:"channel"`
		}
		if json.Unmarshal(data, &resp) != nil || len(resp.Channel.Alternatives) == 0 {
			continue
		}
		text := resp.Channel.Alternatives[0].Transcript
		if text == "" {
			continue
		}
		if resp.IsFinal {
			_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", s.cfg.Language), pipeline.Downstream)
		} else {
			_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, "", s.cfg.Language), pipeline.Downstream)
		}
	}
}
