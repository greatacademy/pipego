package speechextra

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
)

const (
	sonioxEndToken       = "<end>"
	sonioxFinalizedToken = "<fin>"
)

// SonioxRealtimeSTTConfig configures a Soniox WebSocket real-time streaming STT processor.
type SonioxRealtimeSTTConfig struct {
	APIKey            string
	Model             string
	Language          string
	LanguageHints     []string
	ContextTerms      []string
	SampleRate        int
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
}

// SonioxRealtimeSTTService streams PCM16 audio to Soniox's real-time WebSocket
// API (`stt-rt-v5` / `stt-rt-v6`) and emits InterimTranscriptionFrame during
// speech and TranscriptionFrame on endpoint or finalization tokens.
type SonioxRealtimeSTTService struct {
	*pipeline.BaseProcessor
	cfg        SonioxRealtimeSTTConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewSonioxRealtimeSTT creates a Soniox WebSocket streaming STT processor.
func NewSonioxRealtimeSTT(cfg SonioxRealtimeSTTConfig) *SonioxRealtimeSTTService {
	if cfg.Model == "" {
		cfg.Model = "stt-rt-v5"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.URL == "" {
		cfg.URL = "wss://stt-rt.soniox.com/transcribe-websocket"
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	s := &SonioxRealtimeSTTService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("SonioxRealtimeSTTService", s.handleFrame)
	return s
}

func (s *SonioxRealtimeSTTService) buildConfigMessage() ([]byte, error) {
	cfgMsg := map[string]any{
		"model":                     s.cfg.Model,
		"audio_format":              "pcm_s16le",
		"sample_rate":               s.cfg.SampleRate,
		"num_channels":              1,
		"enable_endpoint_detection": true,
	}
	if s.cfg.APIKey != "" {
		cfgMsg["api_key"] = s.cfg.APIKey
	}
	hints := cleanStringList(s.cfg.LanguageHints)
	if len(hints) == 0 && strings.TrimSpace(s.cfg.Language) != "" {
		hints = []string{strings.TrimSpace(s.cfg.Language)}
	}
	if len(hints) > 0 {
		cfgMsg["language_hints"] = hints
	}
	if terms := cleanStringList(s.cfg.ContextTerms); len(terms) > 0 {
		cfgMsg["context"] = map[string]any{"terms": terms}
	}
	return json.Marshal(cfgMsg)
}

func (s *SonioxRealtimeSTTService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial soniox stt: %w", err)
	}
	initMsg, err := s.buildConfigMessage()
	if err != nil {
		_ = conn.Close(ws.StatusInternalError, "config marshal failed")
		return nil, err
	}
	if err := conn.Write(ctx, ws.MessageText, initMsg); err != nil {
		_ = conn.Close(ws.StatusInternalError, "config send failed")
		return nil, fmt.Errorf("send soniox stt config: %w", err)
	}
	return conn, nil
}

// Start connects to Soniox's real-time STT WebSocket endpoint and sends the initial configuration.
func (s *SonioxRealtimeSTTService) Start(ctx context.Context) error {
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

// Stop sends the empty end-of-audio sentinel and closes the WebSocket connection.
func (s *SonioxRealtimeSTTService) Stop(ctx context.Context) error {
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
		_ = conn.Write(ctx, ws.MessageText, []byte{})
		_ = conn.Close(ws.StatusNormalClosure, "stop")
	}
	return s.BaseProcessor.Stop(ctx)
}

func (s *SonioxRealtimeSTTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputAudioRawFrame:
		if len(f.Audio) > 0 {
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			if conn != nil {
				_ = conn.Write(ctx, ws.MessageBinary, f.Audio)
			}
		}
		return nil
	case *frames.UserStoppedSpeakingFrame:
		s.mu.Lock()
		conn := s.conn
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Write(ctx, ws.MessageText, []byte(`{"type":"finalize"}`))
		}
		return s.PushFrame(ctx, frame, dir)
	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *SonioxRealtimeSTTService) keepaliveLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.KeepaliveInterval)
	defer ticker.Stop()
	payload := []byte(`{"type":"keepalive"}`)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			conn := s.conn
			s.mu.Unlock()
			if conn != nil {
				_ = conn.Write(ctx, ws.MessageText, payload)
			}
		}
	}
}

func (s *SonioxRealtimeSTTService) reconnect(ctx context.Context) *ws.Conn {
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

type sonioxToken struct {
	Text     string `json:"text"`
	IsFinal  bool   `json:"is_final"`
	Language string `json:"language"`
}

func isSonioxEndToken(tok sonioxToken) bool {
	return tok.Text == sonioxEndToken || tok.Text == sonioxFinalizedToken
}

func (s *SonioxRealtimeSTTService) defaultLang(tokens []sonioxToken) string {
	for _, t := range tokens {
		if t.Language != "" {
			return t.Language
		}
	}
	if s.cfg.Language != "" {
		return s.cfg.Language
	}
	if len(s.cfg.LanguageHints) > 0 {
		return s.cfg.LanguageHints[0]
	}
	return "en"
}

func (s *SonioxRealtimeSTTService) readLoop(ctx context.Context) {
	var finalBuf []sonioxToken

	flushFinal := func() {
		if len(finalBuf) == 0 {
			return
		}
		var sb strings.Builder
		for _, tok := range finalBuf {
			sb.WriteString(tok.Text)
		}
		text := strings.TrimSpace(sb.String())
		lang := s.defaultLang(finalBuf)
		finalBuf = finalBuf[:0]
		if text != "" {
			_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", lang), pipeline.Downstream)
		}
	}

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
			finalBuf = finalBuf[:0]
			continue
		}
		var resp struct {
			Tokens       []sonioxToken `json:"tokens"`
			ErrorCode    int           `json:"error_code"`
			ErrorMessage string        `json:"error_message"`
		}
		if json.Unmarshal(data, &resp) != nil {
			continue
		}
		if resp.ErrorCode != 0 {
			msg := resp.ErrorMessage
			if msg == "" {
				msg = fmt.Sprintf("soniox stt error %d", resp.ErrorCode)
			}
			_ = s.PushError(ctx, msg, nil, false)
			continue
		}

		var nonFinal []sonioxToken
		for _, tok := range resp.Tokens {
			if tok.IsFinal {
				if isSonioxEndToken(tok) {
					flushFinal()
				} else {
					finalBuf = append(finalBuf, tok)
				}
			} else if !isSonioxEndToken(tok) {
				nonFinal = append(nonFinal, tok)
			}
		}

		if len(finalBuf) > 0 || len(nonFinal) > 0 {
			var sb strings.Builder
			for _, tok := range finalBuf {
				sb.WriteString(tok.Text)
			}
			for _, tok := range nonFinal {
				sb.WriteString(tok.Text)
			}
			if text := strings.TrimSpace(sb.String()); text != "" {
				lang := s.defaultLang(nonFinal)
				if lang == "en" && len(finalBuf) > 0 {
					lang = s.defaultLang(finalBuf)
				}
				_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, "", lang), pipeline.Downstream)
			}
		}
	}
}

// SonioxTTSConfig configures a Soniox WebSocket real-time TTS processor.
type SonioxTTSConfig struct {
	APIKey            string
	Model             string
	Voice             string
	Language          string
	SampleRate        int
	Speed             float64
	URL               string
	KeepaliveInterval time.Duration
	ReconnectBackoff  time.Duration
	ExpressionAdapter *llm.ExpressionAdapter
	TextTransform     func(string) string
}

// SonioxTTSService streams sentence-segmented text to Soniox's real-time TTS
// WebSocket endpoint (`tts-rt-v2`) and emits TTSAudioRawFrame and
// TTSStoppedFrame downstream with per-stream cancellation on InterruptionFrame.
type SonioxTTSService struct {
	*pipeline.BaseProcessor
	cfg              SonioxTTSConfig
	mu               sync.Mutex
	conn             *ws.Conn
	readCancel       context.CancelFunc
	streamID         string
	streamConfigured bool
	streamSeq        atomic.Uint64
	sentBuf          strings.Builder
}

// NewSonioxTTS creates a Soniox WebSocket real-time TTS processor.
func NewSonioxTTS(cfg SonioxTTSConfig) *SonioxTTSService {
	if cfg.Model == "" {
		cfg.Model = "tts-rt-v2"
	}
	if cfg.Voice == "" {
		cfg.Voice = "Bryce"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.URL == "" {
		cfg.URL = "wss://tts-rt.soniox.com/tts-websocket"
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = 15 * time.Second
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 100 * time.Millisecond
	}
	s := &SonioxTTSService{cfg: cfg, streamID: "stream-1"}
	s.streamSeq.Store(1)
	s.BaseProcessor = pipeline.NewBaseProcessor("SonioxTTSService", s.handleFrame)
	return s
}

func (s *SonioxTTSService) dial(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial soniox tts: %w", err)
	}
	return conn, nil
}

// Start connects to Soniox's real-time TTS WebSocket endpoint.
func (s *SonioxTTSService) Start(ctx context.Context) error {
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

// Stop closes the Soniox TTS WebSocket connection.
func (s *SonioxTTSService) Stop(ctx context.Context) error {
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

func (s *SonioxTTSService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		s.mu.Lock()
		conn := s.conn
		oldID := s.streamID
		wasConfigured := s.streamConfigured
		s.streamID = fmt.Sprintf("stream-%d", s.streamSeq.Add(1))
		s.streamConfigured = false
		s.sentBuf.Reset()
		s.mu.Unlock()
		if conn != nil && wasConfigured {
			cancelMsg, _ := json.Marshal(map[string]any{
				"stream_id": oldID,
				"cancel":    true,
			})
			_ = conn.Write(ctx, ws.MessageText, cancelMsg)
		}
		return s.PushFrame(ctx, frame, dir)

	case *frames.TTSSpeakFrame:
		if err := s.sendChunk(ctx, f.Text, true); err != nil {
			return err
		}
		return nil

	case *frames.LLMTextFrame:
		if f.SkipTTS {
			return s.PushFrame(ctx, frame, dir)
		}
		for _, sent := range s.pushToken(f.Text) {
			if err := s.sendChunk(ctx, sent, false); err != nil {
				return err
			}
		}
		return nil

	case *frames.LLMFullResponseEndFrame:
		rem := s.flushSentBuf()
		if rem != "" {
			if err := s.sendChunk(ctx, rem, true); err != nil {
				return err
			}
		} else {
			s.endCurrentStream(ctx)
		}
		return s.PushFrame(ctx, frame, dir)

	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *SonioxTTSService) pushToken(tok string) []string {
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

func (s *SonioxTTSService) flushSentBuf() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	rem := strings.TrimSpace(s.sentBuf.String())
	s.sentBuf.Reset()
	return rem
}

func (s *SonioxTTSService) ensureStreamConfig(ctx context.Context, conn *ws.Conn, streamID string) error {
	cfgMsg := map[string]any{
		"stream_id":         streamID,
		"model":             s.cfg.Model,
		"voice":             s.cfg.Voice,
		"audio_format":      "pcm_s16le",
		"sample_rate":       s.cfg.SampleRate,
		"return_timestamps": true,
	}
	if s.cfg.Language != "" {
		cfgMsg["language"] = s.cfg.Language
	}
	if s.cfg.Speed > 0 {
		cfgMsg["speed"] = s.cfg.Speed
	}
	raw, err := json.Marshal(cfgMsg)
	if err != nil {
		return err
	}
	return conn.Write(ctx, ws.MessageText, raw)
}

func (s *SonioxTTSService) sendChunk(ctx context.Context, raw string, endStream bool) error {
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
	streamID := s.streamID
	needConfig := !s.streamConfigured
	if needConfig && conn != nil {
		s.streamConfigured = true
	}
	if endStream {
		s.streamID = fmt.Sprintf("stream-%d", s.streamSeq.Add(1))
		s.streamConfigured = false
	}
	s.mu.Unlock()

	if conn == nil {
		return nil
	}
	if needConfig {
		if err := s.ensureStreamConfig(ctx, conn, streamID); err != nil {
			return err
		}
	}
	_ = s.PushFrame(ctx, frames.NewTTSTextFrame(raw), pipeline.Downstream)
	msg, err := json.Marshal(map[string]any{
		"stream_id": streamID,
		"text":      text,
		"text_end":  endStream,
	})
	if err != nil {
		return err
	}
	_ = conn.Write(ctx, ws.MessageText, msg)
	return nil
}

func (s *SonioxTTSService) endCurrentStream(ctx context.Context) {
	s.mu.Lock()
	conn := s.conn
	streamID := s.streamID
	configured := s.streamConfigured
	if configured {
		s.streamID = fmt.Sprintf("stream-%d", s.streamSeq.Add(1))
		s.streamConfigured = false
	}
	s.mu.Unlock()
	if conn != nil && configured {
		msg, _ := json.Marshal(map[string]any{
			"stream_id": streamID,
			"text":      "",
			"text_end":  true,
		})
		_ = conn.Write(ctx, ws.MessageText, msg)
	}
}

func (s *SonioxTTSService) keepaliveLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.KeepaliveInterval)
	defer ticker.Stop()
	ping := []byte(`{"keep_alive":true}`)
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

func (s *SonioxTTSService) reconnect(ctx context.Context) *ws.Conn {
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
			s.streamConfigured = false
			s.mu.Unlock()
			if old != nil {
				_ = old.Close(ws.StatusNormalClosure, "reconnected")
			}
			return conn
		}
		backoff = min(2*time.Second, backoff*2)
	}
}

func (s *SonioxTTSService) readLoop(ctx context.Context) {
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
			StreamID     string `json:"stream_id"`
			Audio        string `json:"audio"`
			Terminated   bool   `json:"terminated"`
			ErrorCode    int    `json:"error_code"`
			ErrorType    string `json:"error_type"`
			ErrorMessage string `json:"error_message"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.ErrorCode != 0 {
			if ev.ErrorType != "invalid_stream_state" {
				msg := ev.ErrorMessage
				if msg == "" {
					msg = fmt.Sprintf("soniox tts error %d", ev.ErrorCode)
				}
				_ = s.PushError(ctx, msg, nil, false)
			}
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(ev.StreamID), pipeline.Downstream)
			continue
		}
		if ev.Audio != "" {
			if pcm, err := base64.StdEncoding.DecodeString(ev.Audio); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
		if ev.Terminated {
			_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(ev.StreamID), pipeline.Downstream)
		}
	}
}

func cleanStringList(items []string) []string {
	var out []string
	for _, item := range items {
		if t := strings.TrimSpace(item); t != "" {
			out = append(out, t)
		}
	}
	return out
}
