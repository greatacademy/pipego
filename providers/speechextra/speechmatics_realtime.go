package speechextra

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// SpeechmaticsRealtimeSTTConfig configures a Speechmatics WebSocket real-time STT processor.
type SpeechmaticsRealtimeSTTConfig struct {
	APIKey            string
	Language          string
	Model             string
	AdditionalVocab   []string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
}

// SpeechmaticsRealtimeSTTService streams PCM16 audio to Speechmatics' real-time
// WebSocket API (`StartRecognition` + `AddPartialTranscript` / `AddTranscript`),
// supporting additional vocabulary hints and automatic reconnection.
type SpeechmaticsRealtimeSTTService struct {
	*pipeline.BaseProcessor
	cfg        SpeechmaticsRealtimeSTTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
	seqNo      atomic.Int64
}

// NewSpeechmaticsRealtimeSTT creates a Speechmatics WebSocket streaming STT processor.
func NewSpeechmaticsRealtimeSTT(cfg SpeechmaticsRealtimeSTTConfig) *SpeechmaticsRealtimeSTTService {
	if cfg.Language == "" {
		cfg.Language = "en"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.URL == "" {
		cfg.URL = "wss://eu2.rt.speechmatics.com/v2"
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	s := &SpeechmaticsRealtimeSTTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("SpeechmaticsRealtimeSTTService", s.handleFrame)
	return s
}

func (s *SpeechmaticsRealtimeSTTService) buildStartRecognition() ([]byte, error) {
	txCfg := map[string]any{
		"language":        s.cfg.Language,
		"enable_partials": true,
	}
	if s.cfg.Model != "" {
		txCfg["operating_point"] = s.cfg.Model
	}
	if vocab := cleanStringList(s.cfg.AdditionalVocab); len(vocab) > 0 {
		entries := make([]map[string]string, 0, len(vocab))
		for _, term := range vocab {
			entries = append(entries, map[string]string{"content": term})
		}
		txCfg["additional_vocab"] = entries
	}
	return json.Marshal(map[string]any{
		"message": "StartRecognition",
		"audio_format": map[string]any{
			"type":        "raw",
			"encoding":    "pcm_s16le",
			"sample_rate": s.cfg.SampleRate,
		},
		"transcription_config": txCfg,
	})
}

func (s *SpeechmaticsRealtimeSTTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial speechmatics stt: %w", err)
	}
	startMsg, err := s.buildStartRecognition()
	if err != nil {
		_ = conn.Close(ws.StatusInternalError, "start marshal failed")
		return nil, err
	}
	if err := conn.Write(ctx, ws.MessageText, startMsg); err != nil {
		_ = conn.Close(ws.StatusInternalError, "start send failed")
		return nil, fmt.Errorf("send speechmatics StartRecognition: %w", err)
	}
	s.seqNo.Store(0)
	return conn, nil
}

// Start connects to Speechmatics' real-time STT WebSocket endpoint and sends StartRecognition.
func (s *SpeechmaticsRealtimeSTTService) Start(ctx context.Context) error {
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

// Stop sends EndOfStream and closes the WebSocket connection.
func (s *SpeechmaticsRealtimeSTTService) Stop(ctx context.Context) error {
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
		eos, _ := json.Marshal(map[string]any{
			"message":     "EndOfStream",
			"last_seq_no": s.seqNo.Load(),
		})
		_ = conn.Write(ctx, ws.MessageText, eos)
		_ = conn.Close(ws.StatusNormalClosure, "stop")
	}
	return s.BaseProcessor.Stop(ctx)
}

func (s *SpeechmaticsRealtimeSTTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	if af, ok := frame.(*frames.InputAudioRawFrame); ok && len(af.Audio) > 0 {
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn != nil {
			if err := conn.Write(ctx, ws.MessageBinary, af.Audio); err == nil {
				s.seqNo.Add(1)
			}
		}
		return nil
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *SpeechmaticsRealtimeSTTService) keepaliveLoop(ctx context.Context) {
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

func (s *SpeechmaticsRealtimeSTTService) reconnect(ctx context.Context) *ws.Conn {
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

func (s *SpeechmaticsRealtimeSTTService) readLoop(ctx context.Context) {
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
			Message  string `json:"message"`
			Reason   string `json:"reason"`
			Metadata struct {
				Transcript string `json:"transcript"`
			} `json:"metadata"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		switch ev.Message {
		case "AddPartialTranscript":
			if text := strings.TrimSpace(ev.Metadata.Transcript); text != "" {
				_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, "", s.cfg.Language), pipeline.Downstream)
			}
		case "AddTranscript":
			if text := strings.TrimSpace(ev.Metadata.Transcript); text != "" {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", s.cfg.Language), pipeline.Downstream)
			}
		case "Error":
			msg := ev.Reason
			if msg == "" {
				msg = "speechmatics stt error"
			}
			_ = s.PushError(ctx, msg, nil, false)
		}
	}
}
