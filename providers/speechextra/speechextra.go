package speechextra

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/pipeline"
)

// STTVendor selects one of the extended speech-to-text backends.
type STTVendor string

const (
	// STTGladia selects Gladia v2 transcription API.
	STTGladia STTVendor = "gladia"
	// STTSoniox selects Soniox low-latency speech recognition API.
	STTSoniox STTVendor = "soniox"
	// STTSpeechmatics selects Speechmatics speech recognition API.
	STTSpeechmatics STTVendor = "speechmatics"
)

// STTConfig configures a Gladia, Soniox, or Speechmatics batch STT processor.
type STTConfig struct {
	Vendor          STTVendor
	APIKey          string
	BaseURL         string
	Model           string
	Language        string
	LanguageHints   []string
	ContextTerms    []string
	AdditionalVocab []string
	SampleRate      int
	HTTPClient      *http.Client
}

// STTService segments spoken user audio between UserStartedSpeakingFrame and
// UserStoppedSpeakingFrame into WAV and transcribes it via Gladia, Soniox, or Speechmatics.
type STTService struct {
	*pipeline.BaseProcessor
	cfg STTConfig
	seg *audio.SpeechSegmentBuffer

	mu     sync.Mutex
	lastSR int
}

// NewGladiaSTT constructs a Gladia STT processor.
func NewGladiaSTT(apiKey, language string, client *http.Client) *STTService {
	return NewSTTService(STTConfig{Vendor: STTGladia, APIKey: apiKey, Language: language, HTTPClient: client})
}

// NewSonioxSTT constructs a Soniox STT processor.
func NewSonioxSTT(apiKey, model, language string, client *http.Client) *STTService {
	return NewSTTService(STTConfig{Vendor: STTSoniox, APIKey: apiKey, Model: model, Language: language, HTTPClient: client})
}

// NewSpeechmaticsSTT constructs a Speechmatics STT processor.
func NewSpeechmaticsSTT(apiKey, language string, client *http.Client) *STTService {
	return NewSTTService(STTConfig{Vendor: STTSpeechmatics, APIKey: apiKey, Language: language, HTTPClient: client})
}

// NewSTTService constructs an STTService for cfg.Vendor.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.Language == "" {
		cfg.Language = "en"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if strings.TrimSpace(cfg.BaseURL) == "" {
		switch cfg.Vendor {
		case STTGladia:
			cfg.BaseURL = "https://api.gladia.io/v2"
		case STTSoniox:
			cfg.BaseURL = "https://api.soniox.com/v1"
		case STTSpeechmatics:
			cfg.BaseURL = "https://asr.api.speechmatics.com/v2"
		default:
			cfg.BaseURL = "https://api.gladia.io/v2"
		}
	}
	s := &STTService{
		cfg:    cfg,
		seg:    audio.NewSpeechSegmentBuffer(cfg.SampleRate, 150*time.Millisecond),
		lastSR: cfg.SampleRate,
	}
	s.BaseProcessor = pipeline.NewBaseProcessor("STT("+string(cfg.Vendor)+")", s.handleFrame)
	return s
}

func (s *STTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		s.seg.StartSpeech()
	case *frames.InputAudioRawFrame:
		if f.SampleRate > 0 {
			s.mu.Lock()
			s.lastSR = f.SampleRate
			s.mu.Unlock()
		}
		s.seg.Append(f.Audio)
	case *frames.UserStoppedSpeakingFrame:
		pcm := s.seg.EndSpeech()
		s.mu.Lock()
		sr := s.lastSR
		s.mu.Unlock()
		if len(pcm) > 0 {
			text, err := s.transcribe(ctx, pcm, sr)
			if err != nil {
				return err
			}
			if strings.TrimSpace(text) != "" {
				if err := s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "user", s.cfg.Language), pipeline.Downstream); err != nil {
					return err
				}
			}
		}
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *STTService) transcribe(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	wav := audio.EncodeWAV(pcm, sampleRate, 1)
	base := strings.TrimRight(s.cfg.BaseURL, "/")

	switch s.cfg.Vendor {
	case STTSoniox:
		model := s.cfg.Model
		if model == "" {
			model = "stt-rt-v5"
		}
		payload := map[string]any{
			"model":      model,
			"language":   s.cfg.Language,
			"audio_b64":  base64.StdEncoding.EncodeToString(wav),
			"audio_type": "wav",
		}
		if len(s.cfg.LanguageHints) > 0 {
			payload["language_hints"] = s.cfg.LanguageHints
		}
		if len(s.cfg.ContextTerms) > 0 {
			payload["context"] = map[string]any{"terms": s.cfg.ContextTerms}
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return "", err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/transcribe", bytes.NewReader(body))
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
		req.Header.Set("Content-Type", "application/json")
		return s.doDecodeTranscript(req)

	case STTGladia, STTSpeechmatics:
		var mpBuf bytes.Buffer
		mw := multipart.NewWriter(&mpBuf)
		part, err := mw.CreateFormFile("audio", "speech.wav")
		if err != nil {
			return "", err
		}
		_, _ = part.Write(wav)
		_ = mw.WriteField("language", s.cfg.Language)
		_ = mw.Close()

		path := "/pre-recorded"
		if s.cfg.Vendor == STTSpeechmatics {
			path = "/jobs"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, &mpBuf)
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
		if s.cfg.Vendor == STTGladia {
			req.Header.Set("x-gladia-key", s.cfg.APIKey)
		} else {
			req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
		}
		return s.doDecodeTranscript(req)
	default:
		return "", fmt.Errorf("unsupported stt vendor %q", s.cfg.Vendor)
	}
}

func (s *STTService) doDecodeTranscript(req *http.Request) (string, error) {
	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("%s stt request: %w", s.cfg.Vendor, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("%s stt status %d: %s", s.cfg.Vendor, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var parsed map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", fmt.Errorf("decode %s stt response: %w", s.cfg.Vendor, err)
	}
	for _, k := range []string{"text", "transcript", "full_transcript"} {
		if v, ok := parsed[k].(string); ok && v != "" {
			return v, nil
		}
	}
	if res, ok := parsed["result"].(map[string]any); ok {
		if tr, ok := res["transcription"].(map[string]any); ok {
			if v, ok := tr["full_transcript"].(string); ok {
				return v, nil
			}
		}
	}
	return "", nil
}

// TTSVendor selects one of the extended text-to-speech backends.
type TTSVendor string

const (
	// TTSFish selects Fish Audio low-latency neural TTS.
	TTSFish TTSVendor = "fish"
	// TTSMiniMax selects MiniMax T2A v2 speech synthesis.
	TTSMiniMax TTSVendor = "minimax"
	// TTSRime selects Rime Mist/Arcana ultra-low-latency conversational TTS.
	TTSRime TTSVendor = "rime"
)

// TTSConfig configures a Fish Audio, MiniMax, or Rime TTS service.
type TTSConfig struct {
	Vendor     TTSVendor
	APIKey     string
	BaseURL    string
	VoiceID    string
	Model      string
	SampleRate int
	HTTPClient *http.Client
}

// NewFishTTS constructs a sentence-segmented Fish Audio PCM TTS service.
func NewFishTTS(apiKey, referenceID string, client *http.Client, opts ...llm.BaseTTSOption) *llm.BaseTTSService {
	return NewTTSService(TTSConfig{Vendor: TTSFish, APIKey: apiKey, VoiceID: referenceID, HTTPClient: client}, opts...)
}

// NewMiniMaxTTS constructs a sentence-segmented MiniMax T2A v2 PCM TTS service.
func NewMiniMaxTTS(apiKey, voiceID, model string, client *http.Client, opts ...llm.BaseTTSOption) *llm.BaseTTSService {
	return NewTTSService(TTSConfig{Vendor: TTSMiniMax, APIKey: apiKey, VoiceID: voiceID, Model: model, HTTPClient: client}, opts...)
}

// NewRimeTTS constructs a sentence-segmented Rime conversational PCM TTS service.
func NewRimeTTS(apiKey, speaker, model string, client *http.Client, opts ...llm.BaseTTSOption) *llm.BaseTTSService {
	return NewTTSService(TTSConfig{Vendor: TTSRime, APIKey: apiKey, VoiceID: speaker, Model: model, HTTPClient: client}, opts...)
}

// NewTTSService constructs an llm.BaseTTSService for Fish Audio, MiniMax, or Rime.
func NewTTSService(cfg TTSConfig, opts ...llm.BaseTTSOption) *llm.BaseTTSService {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if strings.TrimSpace(cfg.BaseURL) == "" {
		switch cfg.Vendor {
		case TTSFish:
			cfg.BaseURL = "https://api.fish.audio/v1"
		case TTSMiniMax:
			cfg.BaseURL = "https://api.minimaxi.chat/v1"
		case TTSRime:
			cfg.BaseURL = "https://users.rime.ai/v1"
		default:
			cfg.BaseURL = "https://users.rime.ai/v1"
		}
	}
	return llm.NewBaseTTSService("TTS("+string(cfg.Vendor)+")", cfg.Model, cfg.SampleRate, func(ctx context.Context, text string, emit func([]byte) error) error {
		base := strings.TrimRight(cfg.BaseURL, "/")
		var endpoint string
		var payload map[string]any

		switch cfg.Vendor {
		case TTSFish:
			endpoint = base + "/tts"
			payload = map[string]any{
				"text":         text,
				"reference_id": cfg.VoiceID,
				"format":       "pcm",
				"sample_rate":  cfg.SampleRate,
			}
		case TTSMiniMax:
			model := cfg.Model
			if model == "" {
				model = "speech-02-turbo"
			}
			endpoint = base + "/t2a_v2"
			payload = map[string]any{
				"model":         model,
				"text":          text,
				"voice_setting": map[string]any{"voice_id": cfg.VoiceID},
				"audio_setting": map[string]any{"format": "pcm", "sample_rate": cfg.SampleRate},
			}
		case TTSRime:
			model := cfg.Model
			if model == "" {
				model = "mistv2"
			}
			endpoint = base + "/rime-tts"
			payload = map[string]any{
				"speaker":      cfg.VoiceID,
				"text":         text,
				"modelId":      model,
				"samplingRate": cfg.SampleRate,
			}
		default:
			return fmt.Errorf("unsupported tts vendor %q", cfg.Vendor)
		}

		body, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "audio/pcm")

		resp, err := cfg.HTTPClient.Do(req)
		if err != nil {
			return fmt.Errorf("%s tts request: %w", cfg.Vendor, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return fmt.Errorf("%s tts status %d: %s", cfg.Vendor, resp.StatusCode, strings.TrimSpace(string(b)))
		}
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if cfg.Vendor == TTSMiniMax && strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
			var mm struct {
				Data struct {
					AudioHex string `json:"audio"`
				} `json:"data"`
			}
			if json.Unmarshal(raw, &mm) == nil && mm.Data.AudioHex != "" {
				pcm, decErr := decodeHexAudio(mm.Data.AudioHex)
				if decErr != nil {
					return decErr
				}
				return emit(pcm)
			}
		}
		return emit(raw)
	}, opts...)
}

func decodeHexAudio(s string) ([]byte, error) {
	out := make([]byte, len(s)/2)
	for i := 0; i+1 < len(s); i += 2 {
		hi, ok1 := fromHex(s[i])
		lo, ok2 := fromHex(s[i+1])
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("invalid minimax hex audio byte at %d", i)
		}
		out[i/2] = (hi << 4) | lo
	}
	return out, nil
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}
