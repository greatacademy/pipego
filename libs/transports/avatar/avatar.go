package avatar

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
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// ProviderKind identifies the real-time avatar vendor backend.
type ProviderKind string

const (
	// ProviderTavus selects Tavus Conversational Video Interface (CVI).
	ProviderTavus ProviderKind = "tavus"
	// ProviderHeyGen selects HeyGen Interactive Streaming Avatar.
	ProviderHeyGen ProviderKind = "heygen"
	// ProviderLemonSlice selects LemonSlice real-time talking avatar.
	ProviderLemonSlice ProviderKind = "lemonslice"
)

// Session describes an initialized remote real-time avatar session.
type Session struct {
	Provider        ProviderKind
	SessionID       string
	ConversationURL string
	StreamWSURL     string
	AccessToken     string
}

// Config configures an AvatarService session and audio-to-video pipeline bridge.
type Config struct {
	Provider   ProviderKind
	APIKey     string
	BaseURL    string
	ReplicaID  string // Tavus replica_id / HeyGen avatar_name / LemonSlice character_id
	PersonaID  string // Tavus persona_id or voice/profile ID
	HTTPClient *http.Client
	// RenderHook optionally intercepts outbound TTS audio chunks (or interruption signals)
	// and returns synchronized lip-synced OutputImageRawFrames (used by WebSocket bridges and tests).
	RenderHook func(ctx context.Context, pcm []byte, sampleRate int, interrupted bool) ([]*frames.OutputImageRawFrame, error)
}

// Service manages a Tavus, HeyGen, or LemonSlice avatar session and acts as a pipeline
// Processor sitting after TTS: it streams TTSAudioRawFrame / OutputAudioRawFrame chunks
// to the avatar renderer, forwards synchronized OutputImageRawFrames downstream, and
// cancels avatar lip-sync immediately on InterruptionFrame.
type Service struct {
	*pipeline.BaseProcessor
	cfg Config

	mu      sync.Mutex
	session *Session
}

// NewService creates a real-time Avatar Service for ProviderTavus, ProviderHeyGen, or ProviderLemonSlice.
func NewService(cfg Config) *Service {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 15 * time.Second}
	}
	if strings.TrimSpace(cfg.BaseURL) == "" {
		switch cfg.Provider {
		case ProviderTavus:
			cfg.BaseURL = "https://tavusapi.com/v2"
		case ProviderHeyGen:
			cfg.BaseURL = "https://api.heygen.com/v1"
		case ProviderLemonSlice:
			cfg.BaseURL = "https://api.lemonslice.com/v1"
		default:
			cfg.BaseURL = "https://tavusapi.com/v2"
		}
	}
	s := &Service{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("AvatarService("+string(cfg.Provider)+")", s.handleFrame)
	return s
}

// NewTavus constructs a Tavus Conversational Video avatar service.
func NewTavus(apiKey, replicaID, personaID string) *Service {
	return NewService(Config{Provider: ProviderTavus, APIKey: apiKey, ReplicaID: replicaID, PersonaID: personaID})
}

// NewHeyGen constructs a HeyGen Streaming Avatar service.
func NewHeyGen(apiKey, avatarID, voiceID string) *Service {
	return NewService(Config{Provider: ProviderHeyGen, APIKey: apiKey, ReplicaID: avatarID, PersonaID: voiceID})
}

// NewLemonSlice constructs a LemonSlice real-time avatar service.
func NewLemonSlice(apiKey, characterID string) *Service {
	return NewService(Config{Provider: ProviderLemonSlice, APIKey: apiKey, ReplicaID: characterID})
}

// CreateSession provisions a remote avatar session via the configured vendor REST API.
func (s *Service) CreateSession(ctx context.Context) (*Session, error) {
	base := strings.TrimRight(s.cfg.BaseURL, "/")
	var endpoint string
	var reqBody map[string]any
	var authHeader, authVal string

	switch s.cfg.Provider {
	case ProviderTavus:
		endpoint = base + "/conversations"
		reqBody = map[string]any{"replica_id": s.cfg.ReplicaID, "persona_id": s.cfg.PersonaID}
		authHeader, authVal = "x-api-key", s.cfg.APIKey
	case ProviderHeyGen:
		endpoint = base + "/streaming.new"
		reqBody = map[string]any{"avatar_name": s.cfg.ReplicaID, "quality": "high"}
		if s.cfg.PersonaID != "" {
			reqBody["voice"] = map[string]any{"voice_id": s.cfg.PersonaID}
		}
		authHeader, authVal = "X-Api-Key", s.cfg.APIKey
	case ProviderLemonSlice:
		endpoint = base + "/sessions"
		reqBody = map[string]any{"character_id": s.cfg.ReplicaID, "audio_encoding": "pcm_s16le"}
		authHeader, authVal = "Authorization", "Bearer "+s.cfg.APIKey
	default:
		return nil, fmt.Errorf("unsupported avatar provider %q", s.cfg.Provider)
	}

	raw, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("marshal avatar session request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("build avatar session request: %w", err)
	}
	req.Header.Set(authHeader, authVal)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("create %s session: %w", s.cfg.Provider, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("%s create session status %d: %s", s.cfg.Provider, resp.StatusCode, strings.TrimSpace(string(b)))
	}

	var parsed map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode %s session: %w", s.cfg.Provider, err)
	}
	sess := parseVendorSession(s.cfg.Provider, parsed)
	s.mu.Lock()
	s.session = sess
	s.mu.Unlock()
	return sess, nil
}

// ActiveSession returns the most recently created avatar Session.
func (s *Service) ActiveSession() *Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.session
}

func parseVendorSession(kind ProviderKind, m map[string]any) *Session {
	sess := &Session{Provider: kind}
	// HeyGen wraps fields under "data"
	if data, ok := m["data"].(map[string]any); ok {
		m = data
	}
	for _, k := range []string{"conversation_id", "session_id", "id"} {
		if v, ok := m[k].(string); ok && v != "" {
			sess.SessionID = v
			break
		}
	}
	if v, ok := m["conversation_url"].(string); ok {
		sess.ConversationURL = v
	}
	for _, k := range []string{"url", "ws_url", "realtime_endpoint"} {
		if v, ok := m[k].(string); ok && v != "" {
			sess.StreamWSURL = v
			break
		}
	}
	if v, ok := m["access_token"].(string); ok {
		sess.AccessToken = v
	}
	return sess
}

// EncodeAudioEvent builds the vendor-specific JSON WebSocket audio event for streaming PCM16 to the avatar.
func (s *Service) EncodeAudioEvent(pcm []byte, sampleRate int) ([]byte, error) {
	b64 := base64.StdEncoding.EncodeToString(pcm)
	switch s.cfg.Provider {
	case ProviderTavus:
		return json.Marshal(map[string]any{
			"message_type": "conversation",
			"event_type":   "conversation.echo",
			"properties":   map[string]any{"audio": b64, "sample_rate": sampleRate},
		})
	case ProviderHeyGen:
		return json.Marshal(map[string]any{
			"type":        "agent.speak",
			"audio":       b64,
			"sample_rate": sampleRate,
		})
	case ProviderLemonSlice:
		return json.Marshal(map[string]any{
			"type":       "input_audio_buffer.append",
			"audio":      b64,
			"sampleRate": sampleRate,
		})
	default:
		return json.Marshal(map[string]any{"audio": b64, "sample_rate": sampleRate})
	}
}

func (s *Service) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		if s.cfg.RenderHook != nil {
			_, _ = s.cfg.RenderHook(ctx, nil, 0, true)
		}
		return s.PushFrame(ctx, frame, dir)
	case *frames.TTSAudioRawFrame:
		if err := s.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		return s.renderAudio(ctx, f.Audio, f.SampleRate)
	case *frames.OutputAudioRawFrame:
		if err := s.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		return s.renderAudio(ctx, f.Audio, f.SampleRate)
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *Service) renderAudio(ctx context.Context, pcm []byte, sampleRate int) error {
	if s.cfg.RenderHook == nil || len(pcm) == 0 {
		return nil
	}
	imgs, err := s.cfg.RenderHook(ctx, pcm, sampleRate, false)
	if err != nil {
		return err
	}
	for _, img := range imgs {
		if img != nil {
			if err := s.PushFrame(ctx, img, pipeline.Downstream); err != nil {
				return err
			}
		}
	}
	return nil
}
