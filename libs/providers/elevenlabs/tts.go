package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures an ElevenLabs WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey            string
	VoiceID           string
	ModelID           string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
}

// TTSService streams text to ElevenLabs stream-input WebSocket and emits TTSAudioRawFrames,
// supporting keepalive, InterruptionFrame flush/reset, and exponential-backoff reconnection.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg        TTSConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewTTSService creates an ElevenLabs TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.ModelID == "" {
		cfg.ModelID = "eleven_flash_v2_5"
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
		cfg.URL = fmt.Sprintf(
			"wss://api.elevenlabs.io/v1/text-to-speech/%s/stream-input?model_id=%s&output_format=pcm_%d",
			cfg.VoiceID, cfg.ModelID, cfg.SampleRate,
		)
	}
	s := &TTSService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("ElevenLabsTTSService", s.handleFrame)
	return s
}

func (s *TTSService) dialAndBOS(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("xi-api-key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial elevenlabs tts: %w", err)
	}
	bos, _ := json.Marshal(map[string]any{"text": " "})
	if err := conn.Write(ctx, ws.MessageText, bos); err != nil {
		_ = conn.Close(ws.StatusInternalError, "bos failed")
		return nil, err
	}
	return conn, nil
}

// Start connects to ElevenLabs WebSocket and sends the BOS handshake message.
func (s *TTSService) Start(ctx context.Context) error {
	conn, err := s.dialAndBOS(ctx)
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
		// Close current stream so readLoop reconnects with a fresh BOS.
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Close(ws.StatusNormalClosure, "interrupted")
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
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	msg, err := json.Marshal(map[string]any{"text": text + " ", "try_trigger_generation": true})
	if err != nil {
		return err
	}
	_ = conn.Write(ctx, ws.MessageText, msg)
	return nil
}

func (s *TTSService) keepaliveLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.KeepaliveInterval)
	defer ticker.Stop()
	ping := []byte(`{"text":" "}`)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			if conn != nil {
				_ = conn.Write(ctx, ws.MessageText, ping)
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
		conn, err := s.dialAndBOS(ctx)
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
			Audio   string `json:"audio"`
			IsFinal bool   `json:"isFinal"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.Audio != "" {
			if pcm, err := base64.StdEncoding.DecodeString(ev.Audio); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
		if ev.IsFinal {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
		}
	}
}
