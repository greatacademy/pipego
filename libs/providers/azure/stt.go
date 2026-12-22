package azure

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// STTConfig configures an Azure Speech Services conversation STT processor.
type STTConfig struct {
	APIKey     string
	Region     string
	Language   string
	SampleRate int
	Endpoint   string
	HTTPClient *http.Client
}

// STTService segments user speech turns via audio.SpeechSegmentBuffer and transcribes
// WAV segments against Azure Speech Services REST Speech-to-Text API.
type STTService struct {
	*pipeline.BaseProcessor
	cfg STTConfig
	seg *audio.SpeechSegmentBuffer

	mu     sync.Mutex
	lastSR int
}

// NewSTTService creates an Azure Speech STTService processor.
func NewSTTService(cfg STTConfig) *STTService {
	if cfg.Region == "" {
		cfg.Region = "eastus"
	}
	if cfg.Language == "" {
		cfg.Language = "en-US"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = fmt.Sprintf("https://%s.stt.speech.microsoft.com/speech/recognition/conversation/cognitiveservices/v1", cfg.Region)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	s := &STTService{
		cfg:    cfg,
		seg:    audio.NewSpeechSegmentBuffer(cfg.SampleRate, 150*time.Millisecond),
		lastSR: cfg.SampleRate,
	}
	s.BaseProcessor = pipeline.NewBaseProcessor("AzureSTTService", s.handleFrame)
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
			text, err := s.recognize(ctx, pcm, sr)
			if err != nil {
				return s.PushError(ctx, s.Name(), err, false)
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

func (s *STTService) recognize(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	wav := audio.EncodeWAV(pcm, sampleRate, 1)
	sep := "?"
	if strings.Contains(s.cfg.Endpoint, "?") {
		sep = "&"
	}
	endpoint := s.cfg.Endpoint + sep + "language=" + url.QueryEscape(s.cfg.Language)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(wav))
	if err != nil {
		return "", fmt.Errorf("build azure stt request: %w", err)
	}
	req.Header.Set("Content-Type", "audio/wav; codecs=audio/pcm; samplerate="+fmt.Sprintf("%d", sampleRate))
	if s.cfg.APIKey != "" {
		req.Header.Set("Ocp-Apim-Subscription-Key", s.cfg.APIKey)
	}

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("azure stt request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("azure stt status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var parsed struct {
		RecognitionStatus string `json:"RecognitionStatus"`
		DisplayText       string `json:"DisplayText"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", fmt.Errorf("decode azure stt: %w", err)
	}
	return parsed.DisplayText, nil
}
