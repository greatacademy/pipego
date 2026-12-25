package assemblyai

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

// STTConfig configures an AssemblyAI Universal-Streaming WebSocket v3 STT processor.
type STTConfig struct {
	APIKey           string
	Model            string
	Language         string
	KeytermsPrompt   []string
	SampleRate       int
	URL              string
	ReconnectBackoff time.Duration
}

// STTService streams 16kHz PCM16 audio to AssemblyAI Universal-Streaming v3
// and emits InterimTranscriptionFrame, TranscriptionFrame, and UserStoppedSpeakingFrame
// when AssemblyAI reports `end_of_turn: true`.
type STTService struct {
	*pipeline.BaseProcessor
	cfg        STTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewSTTService creates an AssemblyAI Universal-Streaming STTService.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.URL == "" {
		cfg.URL = buildAssemblyAIURL("wss://streaming.assemblyai.com/v3/ws", cfg)
	}
	s := &STTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("AssemblyAISTTService", s.handleFrame)
	return s
}

// EndpointURL returns the resolved AssemblyAI WebSocket URL including query parameters.
func (s *STTService) EndpointURL() string {
	return s.cfg.URL
}

func buildAssemblyAIURL(base string, cfg STTConfig) string {
	q := url.Values{}
	q.Set("sample_rate", strconv.Itoa(cfg.SampleRate))
	q.Set("encoding", "pcm_s16le")
	if cfg.Model != "" {
		q.Set("speech_model", cfg.Model)
	}
	if cfg.Language != "" {
		q.Set("language_code", cfg.Language)
	}
	var terms []string
	for _, t := range cfg.KeytermsPrompt {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			terms = append(terms, trimmed)
		}
	}
	if len(terms) > 0 {
		if b, err := json.Marshal(terms); err == nil {
			q.Set("keyterms_prompt", string(b))
		}
	}
	return base + "?" + q.Encode()
}

func (s *STTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial assemblyai stt: %w", err)
	}
	return conn, nil
}

// Start connects to AssemblyAI's WebSocket endpoint.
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
	return nil
}

// Stop sends a Terminate message and closes the WebSocket connection.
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
		_ = conn.Write(ctx, ws.MessageText, []byte(`{"type":"Terminate"}`))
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

func (s *STTService) reconnect(ctx context.Context) *ws.Conn {
	backoff := s.cfg.ReconnectBackoff
	for {
		if ctx.Err() != nil {
			return nil
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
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
		var ev struct {
			Type       string `json:"type"`
			Transcript string `json:"transcript"`
			EndOfTurn  bool   `json:"end_of_turn"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.Type != "Turn" || ev.Transcript == "" {
			continue
		}
		lang := s.cfg.Language
		if lang == "" {
			lang = "en"
		}
		if ev.EndOfTurn {
			_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(ev.Transcript, "", lang), pipeline.Downstream)
		} else {
			_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(ev.Transcript, "", lang), pipeline.Downstream)
		}
	}
}
