package azure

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

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const (
	defaultVoiceLiveAPIVersion = "2025-10-01"
	defaultVoiceLiveModel      = "gpt-4o-realtime-preview"
	defaultVoiceLiveSampleRate = 24000
)

// VoiceLiveVoice configures the Azure Voice Live output voice (Azure Neural /
// DragonHD or OpenAI voice).
type VoiceLiveVoice struct {
	// Name is the voice identifier (e.g. "en-US-Ava:DragonHDLatestNeural" or "alloy").
	Name string `json:"name"`
	// Type is "azure-standard", "azure-custom", or "openai" (defaults to "azure-standard").
	Type string `json:"type,omitempty"`
	// Temperature optionally tunes expressive Neural HD voice synthesis.
	Temperature *float64 `json:"temperature,omitempty"`
}

// VoiceLiveTurnDetection configures server-side semantic or acoustic turn detection.
type VoiceLiveTurnDetection struct {
	// Type defaults to "azure_semantic_vad" (also supports "azure_semantic_vad_multilingual", "server_vad").
	Type              string  `json:"type"`
	Threshold         float64 `json:"threshold,omitempty"`
	PrefixPaddingMs   int     `json:"prefix_padding_ms,omitempty"`
	SilenceDurationMs int     `json:"silence_duration_ms,omitempty"`
	RemoveFillerWords bool    `json:"remove_filler_words,omitempty"`
}

// VoiceLiveConfig configures an Azure AI Foundry Voice Live real-time
// speech-to-speech WebSocket processor (`/voice-live/realtime`).
type VoiceLiveConfig struct {
	// Endpoint is the Azure AI Foundry resource endpoint (e.g. "https://<resource>.services.ai.azure.com"
	// or a full WebSocket URL "wss://<resource>.services.ai.azure.com/voice-live/realtime").
	Endpoint string
	// APIKey authenticates via the `api-key` header (used when BearerToken is empty).
	APIKey string
	// BearerToken authenticates via Microsoft Entra ID (`Authorization: Bearer <token>`).
	BearerToken string
	// APIVersion defaults to "2025-10-01".
	APIVersion string
	// Model defaults to "gpt-4o-realtime-preview".
	Model string
	// Instructions sets system prompt instructions in `session.update`.
	Instructions string
	// Voice selects Azure Neural / DragonHD or OpenAI voice (defaults to en-US-Ava:DragonHDLatestNeural).
	Voice *VoiceLiveVoice
	// TurnDetection configures Azure Semantic VAD or server VAD (defaults to azure_semantic_vad).
	TurnDetection *VoiceLiveTurnDetection
	// DisableTurnDetection disables server turn detection (`turn_detection: null`).
	DisableTurnDetection bool
	// NoiseReduction defaults to "azure_deep_noise_suppression" ("none" disables it).
	NoiseReduction string
	// EchoCancellation defaults to "server_echo_cancellation" ("none" disables it).
	EchoCancellation string
	// TranscriptionModel defaults to "whisper-1" ("none" disables input audio transcription).
	TranscriptionModel string
	// SampleRate defaults to 24000 Hz PCM16 mono.
	SampleRate int
	// Context optionally supplies tools and records assistant/tool messages.
	Context          *llm.Context
	DisableReconnect bool
	ReconnectBackoff time.Duration
}

// VoiceLiveService connects to the Azure AI Foundry Voice Live WebSocket API
// with Azure Semantic VAD, Deep Noise Suppression, Echo Cancellation, Neural HD
// voices, tool calling, interruption cancellation, and automatic reconnection.
type VoiceLiveService struct {
	*pipeline.BaseProcessor
	cfg        VoiceLiveConfig
	wsURL      string
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewVoiceLiveService creates an Azure Voice Live speech-to-speech processor.
func NewVoiceLiveService(cfg VoiceLiveConfig) (*VoiceLiveService, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, fmt.Errorf("azure voice live endpoint is required")
	}
	if cfg.APIVersion == "" {
		cfg.APIVersion = defaultVoiceLiveAPIVersion
	}
	if cfg.Model == "" {
		cfg.Model = defaultVoiceLiveModel
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = defaultVoiceLiveSampleRate
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 150 * time.Millisecond
	}
	if cfg.Voice == nil {
		cfg.Voice = &VoiceLiveVoice{
			Name: "en-US-Ava:DragonHDLatestNeural",
			Type: "azure-standard",
		}
	} else if cfg.Voice.Type == "" {
		cfg.Voice.Type = "azure-standard"
	}
	if !cfg.DisableTurnDetection && cfg.TurnDetection == nil {
		cfg.TurnDetection = &VoiceLiveTurnDetection{
			Type:              "azure_semantic_vad",
			Threshold:         0.5,
			PrefixPaddingMs:   300,
			SilenceDurationMs: 500,
		}
	}
	if cfg.NoiseReduction == "" {
		cfg.NoiseReduction = "azure_deep_noise_suppression"
	}
	if cfg.EchoCancellation == "" {
		cfg.EchoCancellation = "server_echo_cancellation"
	}
	if cfg.TranscriptionModel == "" {
		cfg.TranscriptionModel = "whisper-1"
	}

	wsURL, err := buildVoiceLiveURL(cfg.Endpoint, cfg.APIVersion, cfg.Model)
	if err != nil {
		return nil, err
	}

	s := &VoiceLiveService{cfg: cfg, wsURL: wsURL}
	s.BaseProcessor = pipeline.NewBaseProcessor("AzureVoiceLiveService", s.handleFrame)
	return s, nil
}

// WebSocketURL returns the resolved Azure Voice Live WebSocket URL.
func (s *VoiceLiveService) WebSocketURL() string { return s.wsURL }

func buildVoiceLiveURL(endpoint, apiVersion, model string) (string, error) {
	raw := strings.TrimSpace(endpoint)
	switch {
	case strings.HasPrefix(raw, "https://"):
		raw = "wss://" + strings.TrimPrefix(raw, "https://")
	case strings.HasPrefix(raw, "http://"):
		raw = "ws://" + strings.TrimPrefix(raw, "http://")
	case !strings.HasPrefix(raw, "wss://") && !strings.HasPrefix(raw, "ws://"):
		raw = "wss://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("parse azure voice live endpoint %q: %w", endpoint, err)
	}
	if !strings.Contains(u.Path, "/voice-live/realtime") {
		u.Path = strings.TrimRight(u.Path, "/") + "/voice-live/realtime"
	}
	q := u.Query()
	if q.Get("api-version") == "" {
		q.Set("api-version", apiVersion)
	}
	if q.Get("model") == "" {
		q.Set("model", model)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (s *VoiceLiveService) buildSessionUpdatePayload() map[string]any {
	sess := map[string]any{
		"modalities":                []string{"text", "audio"},
		"input_audio_format":        "pcm16",
		"output_audio_format":       "pcm16",
		"input_audio_sampling_rate": s.cfg.SampleRate,
		"voice":                     s.cfg.Voice,
	}
	if s.cfg.Instructions != "" {
		sess["instructions"] = s.cfg.Instructions
	}
	if s.cfg.DisableTurnDetection {
		sess["turn_detection"] = nil
	} else if s.cfg.TurnDetection != nil {
		sess["turn_detection"] = s.cfg.TurnDetection
	}
	if !strings.EqualFold(s.cfg.NoiseReduction, "none") {
		sess["input_audio_noise_reduction"] = map[string]any{"type": s.cfg.NoiseReduction}
	}
	if !strings.EqualFold(s.cfg.EchoCancellation, "none") {
		sess["input_audio_echo_cancellation"] = map[string]any{"type": s.cfg.EchoCancellation}
	}
	if !strings.EqualFold(s.cfg.TranscriptionModel, "none") {
		sess["input_audio_transcription"] = map[string]any{"model": s.cfg.TranscriptionModel}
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
		}
	}
	return map[string]any{
		"type":    "session.update",
		"session": sess,
	}
}

func (s *VoiceLiveService) dialAndConfigure(ctx context.Context) (*ws.Conn, error) {
	hdr := http.Header{}
	if s.cfg.BearerToken != "" {
		hdr.Set("Authorization", "Bearer "+s.cfg.BearerToken)
	} else if s.cfg.APIKey != "" {
		hdr.Set("api-key", s.cfg.APIKey)
	}

	conn, _, err := ws.Dial(ctx, s.wsURL, &ws.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, fmt.Errorf("dial azure voice live: %w", err)
	}

	raw, err := json.Marshal(s.buildSessionUpdatePayload())
	if err != nil {
		_ = conn.Close(ws.StatusInternalError, "marshal session.update")
		return nil, err
	}
	if err := conn.Write(ctx, ws.MessageText, raw); err != nil {
		_ = conn.Close(ws.StatusInternalError, "write session.update")
		return nil, fmt.Errorf("azure voice live session.update: %w", err)
	}
	return conn, nil
}

func (s *VoiceLiveService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.StartFrame:
		if err := s.connect(ctx); err != nil {
			_ = s.PushError(ctx, "azure voice live connect failed", err, true)
			return err
		}
		return s.PushFrame(ctx, frame, dir)
	case *frames.EndFrame, *frames.CancelFrame:
		s.closeConn()
		return s.PushFrame(ctx, frame, dir)
	case *frames.InterruptionFrame:
		_ = s.sendJSON(ctx, map[string]any{"type": "response.cancel"})
		_ = s.sendJSON(ctx, map[string]any{"type": "input_audio_buffer.clear"})
		return s.PushFrame(ctx, frame, dir)
	case *frames.InputAudioRawFrame:
		if len(f.Audio) > 0 {
			_ = s.sendJSON(ctx, map[string]any{
				"type":  "input_audio_buffer.append",
				"audio": base64.StdEncoding.EncodeToString(f.Audio),
			})
		}
		return nil
	case *llm.ContextFrame:
		if f.Context != nil {
			msgs := f.Context.Messages()
			for i := len(msgs) - 1; i >= 0; i-- {
				if msgs[i].Role == llm.RoleUser && msgs[i].Content != "" {
					_ = s.sendJSON(ctx, map[string]any{
						"type": "conversation.item.create",
						"item": map[string]any{
							"type": "message",
							"role": "user",
							"content": []map[string]any{
								{"type": "input_text", "text": msgs[i].Content},
							},
						},
					})
					_ = s.sendJSON(ctx, map[string]any{"type": "response.create"})
					break
				}
			}
		}
		return nil
	default:
		return s.PushFrame(ctx, frame, dir)
	}
}

func (s *VoiceLiveService) connect(ctx context.Context) error {
	conn, err := s.dialAndConfigure(ctx)
	if err != nil {
		return err
	}
	readCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.conn = conn
	s.readCancel = cancel
	s.mu.Unlock()

	s.Go(func() {
		s.readLoop(readCtx, conn)
	})
	return nil
}

// Stop closes the active Azure Voice Live WebSocket before stopping the base processor.
func (s *VoiceLiveService) Stop(ctx context.Context) error {
	s.closeConn()
	return s.BaseProcessor.Stop(ctx)
}

func (s *VoiceLiveService) closeConn() {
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
		_ = conn.Close(ws.StatusNormalClosure, "closed")
	}
}

func (s *VoiceLiveService) sendJSON(ctx context.Context, payload any) error {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.Write(ctx, ws.MessageText, raw)
}

func (s *VoiceLiveService) readLoop(ctx context.Context, conn *ws.Conn) {
	cur := conn
	for {
		if ctx.Err() != nil {
			return
		}
		_, data, err := cur.Read(ctx)
		if err != nil {
			if ctx.Err() != nil || s.cfg.DisableReconnect {
				return
			}
			_ = cur.Close(ws.StatusGoingAway, "reconnecting")
			nextConn, rerr := s.reconnect(ctx)
			if rerr != nil {
				return
			}
			cur = nextConn
			continue
		}
		s.handleEvent(ctx, data)
	}
}

func (s *VoiceLiveService) reconnect(ctx context.Context) (*ws.Conn, error) {
	backoff := s.cfg.ReconnectBackoff
	for {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		conn, err := s.dialAndConfigure(ctx)
		if err == nil {
			s.mu.Lock()
			s.conn = conn
			s.mu.Unlock()
			return conn, nil
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (s *VoiceLiveService) handleEvent(ctx context.Context, raw []byte) {
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		return
	}
	evType, _ := ev["type"].(string)

	switch evType {
	case "input_audio_buffer.speech_started":
		_ = s.PushFrame(ctx, frames.NewInterruptionFrame(), pipeline.Downstream)
		_ = s.PushFrame(ctx, frames.NewUserStartedSpeakingFrame(), pipeline.Downstream)
	case "input_audio_buffer.speech_stopped":
		_ = s.PushFrame(ctx, frames.NewUserStoppedSpeakingFrame(), pipeline.Downstream)
	case "conversation.item.input_audio_transcription.completed":
		if tr, _ := ev["transcript"].(string); tr != "" {
			_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(tr, "", ""), pipeline.Downstream)
		}
	case "response.created":
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
	case "response.audio.delta":
		if delta, _ := ev["delta"].(string); delta != "" {
			if pcm, err := base64.StdEncoding.DecodeString(delta); err == nil && len(pcm) > 0 {
				_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, s.cfg.SampleRate, 1), pipeline.Downstream)
			}
		}
	case "response.audio_transcript.delta", "response.text.delta":
		if delta, _ := ev["delta"].(string); delta != "" {
			_ = s.PushFrame(ctx, frames.NewLLMTextFrame(delta), pipeline.Downstream)
		}
	case "response.function_call_arguments.done":
		callID, _ := ev["call_id"].(string)
		name, _ := ev["name"].(string)
		argsRaw, _ := ev["arguments"].(string)
		var args map[string]any
		if strings.TrimSpace(argsRaw) != "" {
			_ = json.Unmarshal([]byte(argsRaw), &args)
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(name, callID, args), pipeline.Downstream)
		var res any
		if s.cfg.Context != nil {
			var callErr error
			res, callErr = s.cfg.Context.InvokeToolCancellable(ctx, callID, name, args)
			if callErr != nil {
				res = map[string]string{"error": callErr.Error()}
			}
		}
		_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(name, callID, args, res, true), pipeline.Downstream)
		outBytes, _ := json.Marshal(res)
		_ = s.sendJSON(ctx, map[string]any{
			"type": "conversation.item.create",
			"item": map[string]any{
				"type":    "function_call_output",
				"call_id": callID,
				"output":  string(outBytes),
			},
		})
		_ = s.sendJSON(ctx, map[string]any{"type": "response.create"})
	case "response.done":
		if respObj, ok := ev["response"].(map[string]any); ok {
			if usage, ok := respObj["usage"].(map[string]any); ok {
				inTok, _ := usage["input_tokens"].(float64)
				outTok, _ := usage["output_tokens"].(float64)
				if inTok > 0 || outTok > 0 {
					_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
						Kind:      frames.MetricsKindLLMUsage,
						Processor: s.Name(),
						Model:     s.cfg.Model,
						PromptTok: int(inTok),
						ComplTok:  int(outTok),
					}), pipeline.Downstream)
				}
			}
		}
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	case "error":
		msg := string(raw)
		if errObj, ok := ev["error"].(map[string]any); ok {
			if m, _ := errObj["message"].(string); m != "" {
				msg = m
			}
		}
		_ = s.PushError(ctx, "azure voice live error", fmt.Errorf("%s", msg), false)
	}
}
