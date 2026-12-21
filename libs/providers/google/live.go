package google

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// LiveConfig configures a Google Gemini Multimodal Live WebSocket processor.
type LiveConfig struct {
	APIKey            string
	Model             string
	SystemInstruction string
	URL               string
}

// LiveService connects to Gemini's BidiGenerateContent WebSocket API for
// low-latency bidirectional audio and text streaming.
type LiveService struct {
	*pipeline.BaseProcessor
	cfg        LiveConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewLiveService creates a Gemini LiveService processor.
func NewLiveService(cfg LiveConfig) *LiveService {
	if cfg.Model == "" {
		cfg.Model = "models/gemini-2.5-flash-native-audio-preview"
	}
	if cfg.URL == "" {
		cfg.URL = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key=" + cfg.APIKey
	}
	s := &LiveService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("GoogleGeminiLiveService", s.handleFrame)
	return s
}

// Start dials the Gemini Live WebSocket endpoint and sends the initial setup message.
func (s *LiveService) Start(ctx context.Context) error {
	conn, _, err := ws.Dial(ctx, s.cfg.URL, nil)
	if err != nil {
		return fmt.Errorf("dial gemini live: %w", err)
	}

	setup := map[string]any{
		"setup": map[string]any{
			"model": s.cfg.Model,
		},
	}
	if s.cfg.SystemInstruction != "" {
		setup["setup"].(map[string]any)["systemInstruction"] = map[string]any{
			"parts": []map[string]any{{"text": s.cfg.SystemInstruction}},
		}
	}
	b, _ := json.Marshal(setup)
	if err := conn.Write(ctx, ws.MessageText, b); err != nil {
		_ = conn.Close(ws.StatusInternalError, "setup failed")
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

// Stop closes the Gemini Live WebSocket connection.
func (s *LiveService) Stop(ctx context.Context) error {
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

func (s *LiveService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	if af, ok := frame.(*frames.InputAudioRawFrame); ok && len(af.Audio) > 0 {
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn != nil {
			msg, _ := json.Marshal(map[string]any{
				"realtimeInput": map[string]any{
					"mediaChunks": []map[string]any{{
						"mimeType": fmt.Sprintf("audio/pcm;rate=%d", af.SampleRate),
						"data":     base64.StdEncoding.EncodeToString(af.Audio),
					}},
				},
			})
			return conn.Write(ctx, ws.MessageText, msg)
		}
		return nil
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *LiveService) readLoop(ctx context.Context) {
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
			ServerContent *struct {
				Interrupted bool `json:"interrupted"`
				ModelTurn   *struct {
					Parts []struct {
						Text       string `json:"text"`
						InlineData *struct {
							MimeType string `json:"mimeType"`
							Data     string `json:"data"`
						} `json:"inlineData"`
					} `json:"parts"`
				} `json:"modelTurn"`
			} `json:"serverContent"`
		}
		if json.Unmarshal(data, &ev) != nil || ev.ServerContent == nil {
			continue
		}
		if ev.ServerContent.Interrupted {
			_ = s.BroadcastInterruption(ctx)
		}
		if ev.ServerContent.ModelTurn != nil {
			for _, part := range ev.ServerContent.ModelTurn.Parts {
				if part.Text != "" {
					_ = s.PushFrame(ctx, frames.NewLLMTextFrame(part.Text), pipeline.Downstream)
				}
				if part.InlineData != nil && part.InlineData.Data != "" {
					if pcm, err := base64.StdEncoding.DecodeString(part.InlineData.Data); err == nil {
						_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, 24000, 1), pipeline.Downstream)
					}
				}
			}
		}
	}
}
