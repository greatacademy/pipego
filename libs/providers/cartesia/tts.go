package cartesia

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures a Cartesia WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey     string
	ModelID    string
	VoiceID    string
	SampleRate int
	URL        string
}

// TTSService streams text to Cartesia over WebSocket and emits TTSAudioRawFrames.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg        TTSConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewTTSService creates a Cartesia TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.ModelID == "" {
		cfg.ModelID = "sonic-2"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.URL == "" {
		cfg.URL = "wss://api.cartesia.ai/tts/websocket?cartesia_version=2025-04-16"
	}
	s := &TTSService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("CartesiaTTSService", s.handleFrame)
	return s
}

// Start connects to Cartesia's WebSocket endpoint.
func (s *TTSService) Start(ctx context.Context) error {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("X-API-Key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return fmt.Errorf("dial cartesia tts: %w", err)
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
	req, err := json.Marshal(map[string]any{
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
	return conn.Write(ctx, ws.MessageText, req)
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
			return
		}
		var ev struct {
			Type string `json:"type"`
			Data string `json:"data"`
			Done bool   `json:"done"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.Type == "chunk" && ev.Data != "" {
			if pcm, err := base64.StdEncoding.DecodeString(ev.Data); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
		if ev.Done || ev.Type == "done" {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
		}
	}
}
