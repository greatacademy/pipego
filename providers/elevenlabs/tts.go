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
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
)

// TTSConfig configures an ElevenLabs WebSocket streaming TTS processor.
type TTSConfig struct {
	APIKey            string
	VoiceID           string
	ModelID           string
	Language          string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
	ExpressionAdapter *llm.ExpressionAdapter
	TextTransform     func(string) string
}

// TTSService streams sentence-segmented text to ElevenLabs stream-input WebSocket,
// emits TTSAudioRawFrames and word-aligned TTSWordTimestampsFrames (parsed from
// ElevenLabs character alignment payloads), and supports keepalive, InterruptionFrame
// flush/reset, and exponential-backoff reconnection.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg        TTSConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
	sentBuf    strings.Builder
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
	if cfg.ExpressionAdapter == nil {
		cfg.ExpressionAdapter = llm.NewElevenLabsExpressionAdapter()
	}
	if cfg.URL == "" {
		q := url.Values{}
		q.Set("model_id", cfg.ModelID)
		q.Set("output_format", fmt.Sprintf("pcm_%d", cfg.SampleRate))
		if cfg.Language != "" {
			q.Set("language_code", cfg.Language)
		}
		u := url.URL{
			Scheme:   "wss",
			Host:     "api.elevenlabs.io",
			Path:     fmt.Sprintf("/v1/text-to-speech/%s/stream-input", cfg.VoiceID),
			RawQuery: q.Encode(),
		}
		cfg.URL = u.String()
	}
	s := &TTSService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("ElevenLabsTTSService", s.handleFrame)
	return s
}

// EndpointURL returns the resolved ElevenLabs TTS WebSocket URL.
func (s *TTSService) EndpointURL() string {
	return s.cfg.URL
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
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		s.mu.Lock()
		conn := s.conn
		s.sentBuf.Reset()
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Close(ws.StatusNormalClosure, "interrupted")
		}
		return s.PushFrame(ctx, frame, dir)

	case *frames.TTSSpeakFrame:
		return s.sendSentence(ctx, f.Text)

	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return s.PushFrame(ctx, frame, dir)
		}
		for _, sent := range s.pushToken(f.Text) {
			if err := s.sendSentence(ctx, sent); err != nil {
				return err
			}
		}
		return nil

	case *frames.LLMFullResponseEndFrame:
		if rem := s.flushSentBuf(); rem != "" {
			if err := s.sendSentence(ctx, rem); err != nil {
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

func (s *TTSService) sendSentence(ctx context.Context, raw string) error {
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
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	_ = s.PushFrame(ctx, frames.NewTTSTextFrame(raw), pipeline.Downstream)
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
		backoff = min(2*time.Second, backoff*2)
	}
}

func parseCharAlignmentToWords(chars []string, startsMs, dursMs []float64) []frames.TTSWordTimestamp {
	var out []frames.TTSWordTimestamp
	var cur strings.Builder
	var wordStart, wordEnd time.Duration
	inWord := false

	for i, ch := range chars {
		var st, dur time.Duration
		if i < len(startsMs) {
			st = time.Duration(startsMs[i] * float64(time.Millisecond))
		}
		if i < len(dursMs) {
			dur = time.Duration(dursMs[i] * float64(time.Millisecond))
		}
		if strings.TrimSpace(ch) == "" {
			if inWord {
				out = append(out, frames.TTSWordTimestamp{Word: cur.String(), Start: wordStart, End: wordEnd})
				cur.Reset()
				inWord = false
			}
			continue
		}
		if !inWord {
			inWord = true
			wordStart = st
		}
		cur.WriteString(ch)
		wordEnd = st + dur
	}
	if inWord {
		out = append(out, frames.TTSWordTimestamp{Word: cur.String(), Start: wordStart, End: wordEnd})
	}
	return out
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
			Audio     string `json:"audio"`
			IsFinal   bool   `json:"isFinal"`
			Alignment *struct {
				Chars            []string  `json:"chars"`
				CharStartTimesMs []float64 `json:"charStartTimesMs"`
				CharDurationsMs  []float64 `json:"charDurationsMs"`
			} `json:"alignment"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.Alignment != nil && len(ev.Alignment.Chars) > 0 {
			if words := parseCharAlignmentToWords(ev.Alignment.Chars, ev.Alignment.CharStartTimesMs, ev.Alignment.CharDurationsMs); len(words) > 0 {
				_ = s.PushFrame(ctx, frames.NewTTSWordTimestampsFrame("", words...), pipeline.Downstream)
			}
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
