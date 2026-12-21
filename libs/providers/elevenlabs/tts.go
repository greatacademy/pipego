package elevenlabs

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

// TTSConfig configures an ElevenLabs WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey     string
	VoiceID    string
	ModelID    string
	SampleRate int
	URL        string
}

// TTSService streams text to ElevenLabs stream-input WebSocket and emits TTSAudioRawFrames.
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

// Start connects to ElevenLabs WebSocket and sends the BOS handshake message.
func (s *TTSService) Start(ctx context.Context) error {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("xi-api-key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return fmt.Errorf("dial elevenlabs tts: %w", err)
	}
	bos, _ := json.Marshal(map[string]any{"text": " "})
	if err := conn.Write(ctx, ws.MessageText, bos); err != nil {
		_ = conn.Close(ws.StatusInternalError, "bos failed")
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
	msg, err := json.Marshal(map[string]any{"text": text + " ", "try_trigger_generation": true})
	if err != nil {
		return err
	}
	return conn.Write(ctx, ws.MessageText, msg)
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
