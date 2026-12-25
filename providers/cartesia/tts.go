package cartesia

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
)

// TTSConfig configures a Cartesia WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey            string
	ModelID           string
	VoiceID           string
	Language          string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
	DisableTimestamps bool
	ExpressionAdapter *llm.ExpressionAdapter
	TextTransform     func(string) string
}

// TTSService streams sentence-segmented text to Cartesia over WebSocket, emits
// TTSAudioRawFrames and native word-aligned TTSWordTimestampsFrames, and supports
// context cancellation on InterruptionFrame, keepalive pings, and auto-reconnection.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg        TTSConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
	contextID  string
	ctxSeq     atomic.Uint64
	sentBuf    strings.Builder
}

// NewTTSService creates a Cartesia TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.ModelID == "" {
		cfg.ModelID = "sonic-2"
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
	if cfg.ExpressionAdapter == nil {
		cfg.ExpressionAdapter = llm.NewCartesiaExpressionAdapter()
	}
	if cfg.URL == "" {
		u := url.URL{
			Scheme:   "wss",
			Host:     "api.cartesia.ai",
			Path:     "/tts/websocket",
			RawQuery: "cartesia_version=2025-04-16",
		}
		cfg.URL = u.String()
	}
	s := &TTSService{cfg: cfg, contextID: "ctx-1"}
	s.ctxSeq.Store(1)
	s.BaseProcessor = pipeline.NewBaseProcessor("CartesiaTTSService", s.handleFrame)
	return s
}

func (s *TTSService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("X-API-Key", s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial cartesia tts: %w", err)
	}
	return conn, nil
}

// Start connects to Cartesia's WebSocket endpoint.
func (s *TTSService) Start(ctx context.Context) error {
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
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		s.mu.Lock()
		conn := s.conn
		oldCtx := s.contextID
		s.contextID = fmt.Sprintf("ctx-%d", s.ctxSeq.Add(1))
		s.sentBuf.Reset()
		s.mu.Unlock()
		if conn != nil && oldCtx != "" {
			cancelMsg, _ := json.Marshal(map[string]any{
				"context_id": oldCtx,
				"cancel":     true,
			})
			_ = conn.Write(ctx, ws.MessageText, cancelMsg)
		}
		return s.PushFrame(ctx, frame, dir)

	case *frames.TTSSpeakFrame:
		return s.sendTranscript(ctx, f.Text, false)

	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return s.PushFrame(ctx, frame, dir)
		}
		for _, sent := range s.pushToken(f.Text) {
			if err := s.sendTranscript(ctx, sent, true); err != nil {
				return err
			}
		}
		return nil

	case *frames.LLMFullResponseEndFrame:
		if rem := s.flushSentBuf(); rem != "" {
			if err := s.sendTranscript(ctx, rem, false); err != nil {
				return err
			}
		}
		return s.PushFrame(ctx, frame, dir)

	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *TTSService) pushToken(tok string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sentBuf.WriteString(tok)
	var out []string
	for {
		cur := s.sentBuf.String()
		idx := llm.FindSentenceBoundary(cur)
		if idx < 0 {
			break
		}
		sent := strings.TrimSpace(cur[:idx])
		rest := cur[idx:]
		s.sentBuf.Reset()
		s.sentBuf.WriteString(rest)
		if sent != "" {
			out = append(out, sent)
		}
	}
	return out
}

func (s *TTSService) flushSentBuf() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	rem := strings.TrimSpace(s.sentBuf.String())
	s.sentBuf.Reset()
	return rem
}

func (s *TTSService) sendTranscript(ctx context.Context, raw string, cont bool) error {
	text := raw
	if s.cfg.ExpressionAdapter != nil {
		text = s.cfg.ExpressionAdapter.Format(text)
	}
	if s.cfg.TextTransform != nil {
		text = s.cfg.TextTransform(text)
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}

	s.mu.Lock()
	conn := s.conn
	ctxID := s.contextID
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	_ = s.PushFrame(ctx, frames.NewTTSTextFrame(raw), pipeline.Downstream)
	payload := map[string]any{
		"context_id":     ctxID,
		"model_id":       s.cfg.ModelID,
		"transcript":     text,
		"continue":       cont,
		"add_timestamps": !s.cfg.DisableTimestamps,
		"voice":          map[string]string{"mode": "id", "id": s.cfg.VoiceID},
		"output_format": map[string]any{
			"container":   "raw",
			"encoding":    "pcm_s16le",
			"sample_rate": s.cfg.SampleRate,
		},
	}
	if s.cfg.Language != "" {
		payload["language"] = s.cfg.Language
	}
	req, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_ = conn.Write(ctx, ws.MessageText, req)
	return nil
}

func (s *TTSService) keepaliveLoop(ctx context.Context) {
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
			if ctx.Err() != nil || s.reconnect(ctx) == nil {
				return
			}
			continue
		}
		var ev struct {
			Type           string `json:"type"`
			ContextID      string `json:"context_id"`
			Data           string `json:"data"`
			Done           bool   `json:"done"`
			WordTimestamps *struct {
				Words []string  `json:"words"`
				Start []float64 `json:"start"`
				End   []float64 `json:"end"`
			} `json:"word_timestamps"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		s.mu.Lock()
		curCtx := s.contextID
		s.mu.Unlock()
		if ev.ContextID != "" && ev.ContextID != curCtx {
			continue
		}
		if ev.Type == "timestamps" && ev.WordTimestamps != nil && len(ev.WordTimestamps.Words) > 0 {
			wts := make([]frames.TTSWordTimestamp, 0, len(ev.WordTimestamps.Words))
			for i, w := range ev.WordTimestamps.Words {
				var st, en time.Duration
				if i < len(ev.WordTimestamps.Start) {
					st = time.Duration(ev.WordTimestamps.Start[i] * float64(time.Second))
				}
				if i < len(ev.WordTimestamps.End) {
					en = time.Duration(ev.WordTimestamps.End[i] * float64(time.Second))
				}
				wts = append(wts, frames.TTSWordTimestamp{Word: w, Start: st, End: en})
			}
			_ = s.PushFrame(ctx, frames.NewTTSWordTimestampsFrame(ev.ContextID, wts...), pipeline.Downstream)
		}
		if ev.Type == "chunk" && ev.Data != "" {
			if pcm, err := base64.StdEncoding.DecodeString(ev.Data); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
		if ev.Done || ev.Type == "done" {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(ev.ContextID), pipeline.Downstream)
		}
	}
}
