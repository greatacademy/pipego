package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures an OpenAI Audio Speech streaming TTS processor.
type TTSConfig struct {
	APIKey     string
	Model      string
	Voice      string
	BaseURL    string
	SampleRate int
	HTTPClient *http.Client
}

// TTSService synthesizes LLMTextFrames / TTSSpeakFrames into 24kHz PCM16 audio via OpenAI Speech API.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg    TTSConfig
	client *http.Client
}

// NewTTSService creates an OpenAI TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "gpt-4o-mini-tts"
	}
	if cfg.Voice == "" {
		cfg.Voice = "alloy"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	s := &TTSService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAITTSService", s.handleFrame)
	return s
}

func (s *TTSService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	var text string
	switch f := frame.(type) {
	case *frames.TTSSpeakFrame:
		text = f.Text
	case *frames.TextFrame:
		if !f.SkipTTS {
			text = f.Text
		}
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
	s.GoTurn(func(turnCtx context.Context) {
		if err := s.synthesize(turnCtx, text); err != nil && turnCtx.Err() == nil {
			_ = s.PushError(context.Background(), "openai tts failed", err, false)
		}
	})
	return nil
}

func (s *TTSService) synthesize(ctx context.Context, text string) error {
	payload, err := json.Marshal(map[string]any{
		"model":           s.cfg.Model,
		"voice":           s.cfg.Voice,
		"input":           text,
		"response_format": "pcm",
	})
	if err != nil {
		return err
	}

	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/audio/speech"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("openai tts request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("openai tts status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(""), pipeline.Downstream)
	defer func() {
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
	}()

	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if err := s.PushFrame(ctx, frames.NewTTSAudioRawFrame(chunk, s.cfg.SampleRate, 1), pipeline.Downstream); err != nil {
				return err
			}
		}
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			return rerr
		}
	}
}

// RealtimeConfig configures an OpenAI Realtime speech-to-speech WebSocket processor.
type RealtimeConfig struct {
	APIKey string
	Model  string
	URL    string
}

// RealtimeService connects directly to the OpenAI Realtime WebSocket API.
type RealtimeService struct {
	*pipeline.BaseProcessor
	cfg        RealtimeConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewRealtimeService creates an OpenAI RealtimeService processor.
func NewRealtimeService(cfg RealtimeConfig) *RealtimeService {
	if cfg.Model == "" {
		cfg.Model = "gpt-4o-realtime-preview"
	}
	if cfg.URL == "" {
		cfg.URL = "wss://api.openai.com/v1/realtime?model=" + cfg.Model
	}
	s := &RealtimeService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAIRealtimeService", s.handleFrame)
	return s
}

// Start dials the Realtime WebSocket endpoint and starts reading server events.
func (s *RealtimeService) Start(ctx context.Context) error {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	hdr.Set("OpenAI-Beta", "realtime=v1")

	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return fmt.Errorf("dial openai realtime: %w", err)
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

// Stop closes the Realtime WebSocket connection and stops the processor.
func (s *RealtimeService) Stop(ctx context.Context) error {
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

func (s *RealtimeService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputAudioRawFrame:
		return s.sendEvent(ctx, map[string]any{
			"type":  "input_audio_buffer.append",
			"audio": base64.StdEncoding.EncodeToString(f.Audio),
		})
	case *frames.InterruptionFrame:
		_ = s.sendEvent(ctx, map[string]any{"type": "response.cancel"})
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *RealtimeService) sendEvent(ctx context.Context, ev map[string]any) error {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return conn.Write(ctx, ws.MessageText, b)
}

func (s *RealtimeService) readLoop(ctx context.Context) {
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
			Type  string `json:"type"`
			Delta string `json:"delta"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "input_audio_buffer.speech_started":
			_ = s.BroadcastInterruption(ctx)
			_ = s.PushFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
		case "input_audio_buffer.speech_stopped":
			_ = s.PushFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
		case "response.audio.delta":
			if pcm, err := base64.StdEncoding.DecodeString(ev.Delta); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, 24000, 1), pipeline.Downstream)
			}
		case "response.audio_transcript.delta":
			if ev.Delta != "" {
				_ = s.PushFrame(ctx, frames.NewLLMTextFrame(ev.Delta), pipeline.Downstream)
			}
		}
	}
}
