package deepgram

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// STTConfig configures a Deepgram streaming WebSocket STT processor.
type STTConfig struct {
	APIKey     string
	Model      string
	Language   string
	SampleRate int
	URL        string
}

// STTService streams InputAudioRawFrames to Deepgram over WebSocket and emits
// InterimTranscriptionFrame and TranscriptionFrame downstream.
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
	if cfg.URL == "" {
		cfg.URL = fmt.Sprintf(
			"wss://api.deepgram.com/v1/listen?model=%s&language=%s&encoding=linear16&sample_rate=%d&interim_results=true",
			cfg.Model, cfg.Language, cfg.SampleRate,
		)
	}
	s := &STTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("DeepgramSTTService", s.handleFrame)
	return s
}

// Start connects to Deepgram's streaming WebSocket endpoint.
func (s *STTService) Start(ctx context.Context) error {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Token "+s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return fmt.Errorf("dial deepgram stt: %w", err)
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
			if err := conn.Write(ctx, ws.MessageBinary, af.Audio); err != nil {
				return err
			}
		}
		return nil
	}
	return s.PushFrame(ctx, frame, dir)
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
			return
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
