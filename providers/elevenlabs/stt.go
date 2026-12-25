package elevenlabs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// STTConfig configures an ElevenLabs Realtime WebSocket STT processor.
type STTConfig struct {
	APIKey                   string
	Model                    string
	Language                 string
	SampleRate               int
	CommitStrategy           string
	Keyterms                 []string
	IncludeTimestamps        bool
	IncludeLanguageDetection bool
	URL                      string
	KeepaliveInterval        time.Duration
	ReconnectBackoff         time.Duration
}

// STTService streams PCM16 audio chunks to ElevenLabs' Realtime STT WebSocket
// API (`scribe_v2_realtime`) and emits InterimTranscriptionFrame and
// TranscriptionFrame downstream.
type STTService struct {
	*pipeline.BaseProcessor
	cfg        STTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewSTTService creates an ElevenLabs Realtime STTService processor.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.Model == "" {
		cfg.Model = "scribe_v2_realtime"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.CommitStrategy == "" {
		cfg.CommitStrategy = "vad"
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	if cfg.URL == "" {
		cfg.URL = buildElevenLabsSTTURL("wss://api.elevenlabs.io/v1/speech-to-text/realtime", cfg)
	}
	s := &STTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("ElevenLabsSTTService", s.handleFrame)
	return s
}

// EndpointURL returns the resolved ElevenLabs Realtime STT WebSocket URL.
func (s *STTService) EndpointURL() string {
	return s.cfg.URL
}

func buildElevenLabsSTTURL(base string, cfg STTConfig) string {
	q := url.Values{}
	q.Set("model_id", cfg.Model)
	if cfg.Language != "" {
		q.Set("language_code", cfg.Language)
	}
	q.Set("audio_format", fmt.Sprintf("pcm_%d", cfg.SampleRate))
	q.Set("commit_strategy", cfg.CommitStrategy)
	for _, term := range cfg.Keyterms {
		if trimmed := strings.TrimSpace(term); trimmed != "" {
			q.Add("keyterms", trimmed)
		}
	}
	if cfg.IncludeTimestamps {
		q.Set("include_timestamps", "true")
	}
	if cfg.IncludeLanguageDetection {
		q.Set("include_language_detection", "true")
	}
	return base + "?" + q.Encode()
}

func (s *STTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("xi-api-key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial elevenlabs stt: %w", err)
	}
	return conn, nil
}

// Start connects to ElevenLabs Realtime STT WebSocket endpoint.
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

// Stop closes the ElevenLabs Realtime STT WebSocket connection.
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

func (s *STTService) writeAudioChunk(ctx context.Context, audio []byte, sampleRate int, commit bool) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return
	}
	if sampleRate <= 0 {
		sampleRate = s.cfg.SampleRate
	}
	msg, err := json.Marshal(map[string]any{
		"message_type":  "input_audio_chunk",
		"audio_base_64": base64.StdEncoding.EncodeToString(audio),
		"commit":        commit,
		"sample_rate":   sampleRate,
	})
	if err != nil {
		return
	}
	_ = conn.Write(ctx, ws.MessageText, msg)
}

func (s *STTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputAudioRawFrame:
		if len(f.Audio) > 0 {
			s.writeAudioChunk(ctx, f.Audio, f.SampleRate, false)
		}
		return nil
	case *frames.UserStoppedSpeakingFrame:
		if s.cfg.CommitStrategy == "manual" {
			s.writeAudioChunk(ctx, nil, s.cfg.SampleRate, true)
		}
		return s.PushFrame(ctx, frame, dir)
	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *STTService) keepaliveLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.KeepaliveInterval)
	defer ticker.Stop()
	// 20ms of silent PCM16 mono audio.
	silence := make([]byte, (s.cfg.SampleRate/50)*2)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.writeAudioChunk(ctx, silence, s.cfg.SampleRate, false)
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
			MessageType  string `json:"message_type"`
			Text         string `json:"text"`
			LanguageCode string `json:"language_code"`
			Error        string `json:"error"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		lang := ev.LanguageCode
		if lang == "" {
			lang = s.cfg.Language
		}
		switch ev.MessageType {
		case "partial_transcript":
			if text := strings.TrimSpace(ev.Text); text != "" {
				_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, "", lang), pipeline.Downstream)
			}
		case "committed_transcript":
			if s.cfg.IncludeTimestamps || s.cfg.IncludeLanguageDetection {
				continue
			}
			if text := strings.TrimSpace(ev.Text); text != "" {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", lang), pipeline.Downstream)
			}
		case "committed_transcript_with_timestamps":
			if text := strings.TrimSpace(ev.Text); text != "" {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", lang), pipeline.Downstream)
			}
		case "error", "auth_error", "quota_exceeded", "transcriber_error", "input_error",
			"invalid_request", "commit_throttled", "unaccepted_terms", "rate_limited",
			"queue_overflow", "resource_exhausted", "session_time_limit_exceeded",
			"chunk_size_exceeded", "insufficient_audio_activity":
			msg := ev.Error
			if msg == "" {
				msg = ev.MessageType
			}
			_ = s.PushError(ctx, "elevenlabs stt: "+msg, nil, false)
		}
	}
}
