package openai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures an OpenAI Audio Speech streaming TTS processor.
type TTSConfig struct {
	APIKey        string
	Model         string
	Voice         string
	BaseURL       string
	SampleRate    int
	HTTPClient    *http.Client
	TextTransform func(string) string
}

// TTSService aggregates streamed LLMTextFrames into complete sentences and synthesizes
// 24kHz PCM16 audio via the OpenAI Speech API, emitting TTSTextFrames, TTSWordTimestampsFrames,
// TTFB MetricsFrames, and TTSAudioRawFrames.
type TTSService struct {
	*llm.BaseTTSService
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
	var opts []llm.BaseTTSOption
	if cfg.TextTransform != nil {
		opts = append(opts, llm.WithTTSTextTransform(cfg.TextTransform))
	}
	s.BaseTTSService = llm.NewBaseTTSService("OpenAITTSService", cfg.Model, cfg.SampleRate, s.synthesizeSentence, opts...)
	return s
}

func (s *TTSService) handleExtraTextFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		if tf, ok := frame.(*frames.TextFrame); ok && !tf.SkipTTS {
			return s.BaseTTSService.ProcessFrame(ctx, frames.NewTTSSpeakFrame(tf.Text), dir)
		}
	}
	return s.BaseTTSService.ProcessFrame(ctx, frame, dir)
}

// ProcessFrame handles TextFrame compatibility alongside BaseTTSService's LLMTextFrame & TTSSpeakFrame.
func (s *TTSService) ProcessFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return s.handleExtraTextFrame(ctx, frame, dir)
}

func (s *TTSService) synthesizeSentence(ctx context.Context, text string, emitAudio func(pcm []byte) error) error {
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

	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if err := emitAudio(buf[:n]); err != nil {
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
	APIKey           string
	Model            string
	Voice            string
	Instructions     string
	URL              string
	Context          *llm.Context
	DisableReconnect bool
	ReconnectBackoff time.Duration
}

// RealtimeService connects to the OpenAI Realtime WebSocket API with session.update
// negotiation, Function Calling tool execution, text/context seeding, interruption
// truncation, and automatic WebSocket reconnection.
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
	if cfg.Voice == "" {
		cfg.Voice = "alloy"
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 150 * time.Millisecond
	}
	if cfg.URL == "" {
		u := url.URL{
			Scheme:   "wss",
			Host:     "api.openai.com",
			Path:     "/v1/realtime",
			RawQuery: "model=" + url.QueryEscape(cfg.Model),
		}
		cfg.URL = u.String()
	}
	s := &RealtimeService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAIRealtimeService", s.handleFrame)
	return s
}

func (s *RealtimeService) dialAndConfigure(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	hdr.Set("OpenAI-Beta", "realtime=v1")

	conn, _, err := ws.Dial(ctx, s.cfg.URL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial openai realtime: %w", err)
	}

	if s.cfg.Instructions != "" || s.cfg.Context != nil {
		sess := map[string]any{
			"voice":               s.cfg.Voice,
			"input_audio_format":  "pcm16",
			"output_audio_format": "pcm16",
		}
		if s.cfg.Instructions != "" {
			sess["instructions"] = s.cfg.Instructions
		}
		if s.cfg.Context != nil {
			schemas := s.cfg.Context.ToolSchemas()
			if len(schemas) > 0 {
				tools := make([]map[string]any, 0, len(schemas))
				for _, ts := range schemas {
					tools = append(tools, map[string]any{
						"type":        "function",
						"name":        ts.Name,
						"description": ts.Description,
						"parameters":  ts.Parameters,
					})
				}
				sess["tools"] = tools
				sess["tool_choice"] = "auto"
			}
		}
		upd, _ := json.Marshal(map[string]any{
			"type":    "session.update",
			"session": sess,
		})
		_ = conn.Write(ctx, ws.MessageText, upd)
	}
	return conn, nil
}

// Start dials the Realtime WebSocket endpoint, sends session.update, and starts reading events.
func (s *RealtimeService) Start(ctx context.Context) error {
	conn, err := s.dialAndConfigure(ctx)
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

// UpdateSession dynamically sends a `session.update` payload over the active Realtime socket.
func (s *RealtimeService) UpdateSession(ctx context.Context, sessionFields map[string]any) error {
	return s.sendEvent(ctx, map[string]any{
		"type":    "session.update",
		"session": sessionFields,
	})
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
	case *frames.TranscriptionFrame:
		if strings.TrimSpace(f.Text) != "" {
			_ = s.sendEvent(ctx, map[string]any{
				"type": "conversation.item.create",
				"item": map[string]any{
					"type": "message",
					"role": "user",
					"content": []map[string]any{{
						"type": "input_text",
						"text": f.Text,
					}},
				},
			})
			return s.sendEvent(ctx, map[string]any{"type": "response.create"})
		}
	case *frames.InterruptionFrame:
		if s.cfg.Context != nil {
			s.cfg.Context.CancelInFlightTools()
		}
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

func (s *RealtimeService) reconnect(ctx context.Context) *ws.Conn {
	if s.cfg.DisableReconnect {
		return nil
	}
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
		conn, err := s.dialAndConfigure(ctx)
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
			if ctx.Err() != nil || s.reconnect(ctx) == nil {
				return
			}
			continue
		}
		var ev struct {
			Type       string `json:"type"`
			Delta      string `json:"delta"`
			Transcript string `json:"transcript"`
			Name       string `json:"name"`
			CallID     string `json:"call_id"`
			Arguments  string `json:"arguments"`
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
		case "conversation.item.input_audio_transcription.completed":
			if ev.Transcript != "" {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(ev.Transcript, "user", ""), pipeline.Downstream)
			}
		case "response.created":
			_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
		case "response.audio.delta":
			if pcm, err := base64.StdEncoding.DecodeString(ev.Delta); err == nil {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, 24000, 1), pipeline.Downstream)
			}
		case "response.audio_transcript.delta":
			if ev.Delta != "" {
				_ = s.PushFrame(ctx, frames.NewLLMTextFrame(ev.Delta), pipeline.Downstream)
			}
		case "response.done":
			_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		case "response.function_call_arguments.done":
			if ev.Name != "" && s.cfg.Context != nil {
				go s.executeToolCall(ctx, ev.Name, ev.CallID, ev.Arguments)
			}
		}
	}
}

func (s *RealtimeService) executeToolCall(ctx context.Context, name, callID, rawArgs string) {
	var args map[string]any
	if rawArgs != "" {
		_ = json.Unmarshal([]byte(rawArgs), &args)
	}
	_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(name, callID, args), pipeline.Downstream)

	res, err := s.cfg.Context.InvokeToolCancellable(ctx, callID, name, args)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		res = map[string]any{"error": err.Error()}
	}
	_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(name, callID, args, res, false), pipeline.Downstream)

	_ = s.sendEvent(ctx, map[string]any{
		"type": "conversation.item.create",
		"item": map[string]any{
			"type":    "function_call_output",
			"call_id": callID,
			"output":  llm.FormatToolResult(res),
		},
	})
	_ = s.sendEvent(ctx, map[string]any{"type": "response.create"})
}
