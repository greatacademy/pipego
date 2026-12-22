package google

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// LiveConfig configures a Google Gemini Multimodal Live WebSocket processor.
type LiveConfig struct {
	APIKey            string
	Model             string
	Voice             string
	SystemInstruction string
	URL               string
	Context           *llm.Context
	DisableReconnect  bool
	ReconnectBackoff  time.Duration
}

// LiveService connects to Gemini's BidiGenerateContent WebSocket API for
// low-latency bidirectional audio, live video/image frames, text turns, and
// Function Calling tool execution with automatic reconnection.
type LiveService struct {
	*pipeline.BaseProcessor
	cfg        LiveConfig
	mu         sync.Mutex
	conn       *ws.Conn
	readCancel context.CancelFunc
}

// NewLiveService creates a Gemini LiveService processor.
func NewLiveService(cfg LiveConfig) *LiveService {
	if cfg.Model == "" {
		cfg.Model = "models/gemini-2.5-flash-native-audio-preview"
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 150 * time.Millisecond
	}
	if cfg.URL == "" {
		u := url.URL{
			Scheme:   "wss",
			Host:     "generativelanguage.googleapis.com",
			Path:     "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent",
			RawQuery: "key=" + url.QueryEscape(cfg.APIKey),
		}
		cfg.URL = u.String()
	}
	s := &LiveService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("GoogleGeminiLiveService", s.handleFrame)
	return s
}

func (s *LiveService) dialAndSetup(ctx context.Context) (*ws.Conn, error) {
	conn, _, err := ws.Dial(ctx, s.cfg.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("dial gemini live: %w", err)
	}

	setupObj := map[string]any{
		"model": s.cfg.Model,
	}
	if s.cfg.Voice != "" {
		setupObj["generationConfig"] = map[string]any{
			"speechConfig": map[string]any{
				"voiceConfig": map[string]any{
					"prebuiltVoiceConfig": map[string]any{"voiceName": s.cfg.Voice},
				},
			},
		}
	}
	if s.cfg.SystemInstruction != "" {
		setupObj["systemInstruction"] = map[string]any{
			"parts": []map[string]any{{"text": s.cfg.SystemInstruction}},
		}
	}
	if s.cfg.Context != nil {
		schemas := s.cfg.Context.ToolSchemas()
		if len(schemas) > 0 {
			decls := make([]map[string]any, 0, len(schemas))
			for _, ts := range schemas {
				d := map[string]any{
					"name":        ts.Name,
					"description": ts.Description,
				}
				if len(ts.Parameters) > 0 {
					d["parameters"] = ts.Parameters
				}
				decls = append(decls, d)
			}
			setupObj["tools"] = []map[string]any{{"functionDeclarations": decls}}
		}
	}

	b, _ := json.Marshal(map[string]any{"setup": setupObj})
	if err := conn.Write(ctx, ws.MessageText, b); err != nil {
		_ = conn.Close(ws.StatusInternalError, "setup failed")
		return nil, err
	}
	return conn, nil
}

// Start dials the Gemini Live WebSocket endpoint and sends the initial setup message.
func (s *LiveService) Start(ctx context.Context) error {
	conn, err := s.dialAndSetup(ctx)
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

// Stop closes the Gemini Live WebSocket connection.
func (s *LiveService) Stop(ctx context.Context) error {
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

func (s *LiveService) writeJSON(ctx context.Context, payload any) error {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.Write(ctx, ws.MessageText, b)
}

func (s *LiveService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputAudioRawFrame:
		if len(f.Audio) > 0 {
			return s.writeJSON(ctx, map[string]any{
				"realtimeInput": map[string]any{
					"mediaChunks": []map[string]any{{
						"mimeType": fmt.Sprintf("audio/pcm;rate=%d", f.SampleRate),
						"data":     base64.StdEncoding.EncodeToString(f.Audio),
					}},
				},
			})
		}
		return nil
	case *frames.InputImageRawFrame:
		if len(f.Image) > 0 {
			mime := "image/jpeg"
			if strings.EqualFold(f.Format, "png") || strings.EqualFold(f.Format, "image/png") {
				mime = "image/png"
			}
			return s.writeJSON(ctx, map[string]any{
				"realtimeInput": map[string]any{
					"mediaChunks": []map[string]any{{
						"mimeType": mime,
						"data":     base64.StdEncoding.EncodeToString(f.Image),
					}},
				},
			})
		}
		return nil
	case *frames.TranscriptionFrame:
		if strings.TrimSpace(f.Text) != "" {
			return s.writeJSON(ctx, map[string]any{
				"clientContent": map[string]any{
					"turns": []map[string]any{{
						"role":  "user",
						"parts": []map[string]any{{"text": f.Text}},
					}},
					"turnComplete": true,
				},
			})
		}
		return nil
	case *frames.InterruptionFrame:
		if s.cfg.Context != nil {
			s.cfg.Context.CancelInFlightTools()
		}
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *LiveService) reconnect(ctx context.Context) *ws.Conn {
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
		conn, err := s.dialAndSetup(ctx)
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

func (s *LiveService) readLoop(ctx context.Context) {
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
			ServerContent *struct {
				Interrupted  bool `json:"interrupted"`
				TurnComplete bool `json:"turnComplete"`
				ModelTurn    *struct {
					Parts []struct {
						Text       string `json:"text"`
						InlineData *struct {
							MimeType string `json:"mimeType"`
							Data     string `json:"data"`
						} `json:"inlineData"`
					} `json:"parts"`
				} `json:"modelTurn"`
			} `json:"serverContent"`
			ToolCall *struct {
				FunctionCalls []struct {
					ID   string         `json:"id"`
					Name string         `json:"name"`
					Args map[string]any `json:"args"`
				} `json:"functionCalls"`
			} `json:"toolCall"`
		}
		if json.Unmarshal(data, &ev) != nil {
			continue
		}
		if ev.ToolCall != nil && s.cfg.Context != nil {
			for _, fc := range ev.ToolCall.FunctionCalls {
				if fc.Name != "" {
					go s.executeToolCall(ctx, fc.ID, fc.Name, fc.Args)
				}
			}
		}
		if ev.ServerContent == nil {
			continue
		}
		if ev.ServerContent.Interrupted {
			_ = s.BroadcastInterruption(ctx)
		}
		if ev.ServerContent.ModelTurn != nil {
			for _, part := range ev.ServerContent.ModelTurn.Parts {
				if part.Text != "" {
					_ = s.PushFrame(ctx, frames.NewLLMTextFrame(part.Text), pipeline.Downstream)
				}
				if part.InlineData != nil && part.InlineData.Data != "" {
					if pcm, err := base64.StdEncoding.DecodeString(part.InlineData.Data); err == nil {
						_ = s.PushFrame(ctx, frames.NewTTSAudioRawFrame(pcm, 24000, 1), pipeline.Downstream)
					}
				}
			}
		}
		if ev.ServerContent.TurnComplete {
			_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
		}
	}
}

func (s *LiveService) executeToolCall(ctx context.Context, callID, name string, args map[string]any) {
	_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(name, callID, args), pipeline.Downstream)
	res, err := s.cfg.Context.InvokeToolCancellable(ctx, callID, name, args)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		res = map[string]any{"error": err.Error()}
	}
	_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(name, callID, args, res, false), pipeline.Downstream)

	respObj, ok := res.(map[string]any)
	if !ok {
		respObj = map[string]any{"result": res}
	}
	_ = s.writeJSON(ctx, map[string]any{
		"toolResponse": map[string]any{
			"functionResponses": []map[string]any{{
				"id":       callID,
				"name":     name,
				"response": respObj,
			}},
		},
	})
}
