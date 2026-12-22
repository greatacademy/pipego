package openai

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

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// WhisperSTTConfig configures an OpenAI / OpenAI-compatible Whisper (/audio/transcriptions) STT service.
type WhisperSTTConfig struct {
	APIKey     string
	BaseURL    string
	Model      string
	Language   string
	Prompt     string
	SampleRate int
	HTTPClient *http.Client
}

// WhisperSTTService segments user speech turns between UserStartedSpeakingFrame and
// UserStoppedSpeakingFrame into WAV files and posts them to /v1/audio/transcriptions
// (compatible with OpenAI whisper-1 / gpt-4o-transcribe and Groq whisper-large-v3-turbo).
type WhisperSTTService struct {
	*pipeline.BaseProcessor
	cfg WhisperSTTConfig
	seg *audio.SpeechSegmentBuffer

	mu     sync.Mutex
	lastSR int
}

// NewWhisperSTTService creates an OpenAI-compatible Whisper STT processor.
func NewWhisperSTTService(cfg WhisperSTTConfig) *WhisperSTTService {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "gpt-4o-mini-transcribe"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	s := &WhisperSTTService{
		cfg:    cfg,
		seg:    audio.NewSpeechSegmentBuffer(cfg.SampleRate, 150*time.Millisecond),
		lastSR: cfg.SampleRate,
	}
	s.BaseProcessor = pipeline.NewBaseProcessor("OpenAIWhisperSTT", s.handleFrame)
	return s
}

func (s *WhisperSTTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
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
			text, err := s.transcribeWAV(ctx, audio.EncodeWAV(pcm, sr, 1))
			if err != nil {
				return s.PushError(ctx, s.Name(), err, false)
			}
			if strings.TrimSpace(text) != "" {
				lang := s.cfg.Language
				if lang == "" {
					lang = "en"
				}
				if err := s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "user", lang), pipeline.Downstream); err != nil {
					return err
				}
			}
		}
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *WhisperSTTService) transcribeWAV(ctx context.Context, wav []byte) (string, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("file", "speech.wav")
	if err != nil {
		return "", fmt.Errorf("create whisper form file: %w", err)
	}
	if _, err := part.Write(wav); err != nil {
		return "", err
	}
	_ = mw.WriteField("model", s.cfg.Model)
	if s.cfg.Language != "" {
		_ = mw.WriteField("language", s.cfg.Language)
	}
	if s.cfg.Prompt != "" {
		_ = mw.WriteField("prompt", s.cfg.Prompt)
	}
	if err := mw.Close(); err != nil {
		return "", err
	}

	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/audio/transcriptions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return "", fmt.Errorf("build whisper request: %w", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if s.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("whisper transcription request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("whisper status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var out struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode whisper transcription: %w", err)
	}
	return out.Text, nil
}

// ImageGenConfig configures an OpenAI /images/generations (gpt-image-1 / dall-e-3) processor.
type ImageGenConfig struct {
	APIKey     string
	BaseURL    string
	Model      string
	Size       string // e.g. "1024x1024"
	Width      int
	Height     int
	HTTPClient *http.Client
}

// NewImageGenService creates an llm.ImageGenService backed by OpenAI's /v1/images/generations endpoint.
func NewImageGenService(cfg ImageGenConfig) *llm.ImageGenService {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		cfg.BaseURL = defaultBaseURL
	}
	if cfg.Model == "" {
		cfg.Model = "gpt-image-1"
	}
	if cfg.Size == "" {
		cfg.Size = "1024x1024"
	}
	if cfg.Width <= 0 {
		cfg.Width = 1024
	}
	if cfg.Height <= 0 {
		cfg.Height = 1024
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}

	return llm.NewImageGenService("OpenAIImageGen", cfg.Model, func(ctx context.Context, prompt string) (llm.GeneratedImage, error) {
		payload, err := json.Marshal(map[string]any{
			"model":  cfg.Model,
			"prompt": prompt,
			"size":   cfg.Size,
			"n":      1,
		})
		if err != nil {
			return llm.GeneratedImage{}, err
		}
		endpoint := strings.TrimRight(cfg.BaseURL, "/") + "/images/generations"
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return llm.GeneratedImage{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		if cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		}

		resp, err := cfg.HTTPClient.Do(req)
		if err != nil {
			return llm.GeneratedImage{}, fmt.Errorf("openai image generation: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return llm.GeneratedImage{}, fmt.Errorf("openai image status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		var out struct {
			Data []struct {
				URL     string `json:"url"`
				B64JSON string `json:"b64_json"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return llm.GeneratedImage{}, fmt.Errorf("decode openai image response: %w", err)
		}
		if len(out.Data) == 0 {
			return llm.GeneratedImage{}, fmt.Errorf("openai image response returned empty data")
		}
		var imgBytes []byte
		if out.Data[0].B64JSON != "" {
			imgBytes, _ = base64.StdEncoding.DecodeString(out.Data[0].B64JSON)
		}
		return llm.GeneratedImage{URL: out.Data[0].URL, Image: imgBytes, Width: cfg.Width, Height: cfg.Height, Format: "png"}, nil
	})
}
