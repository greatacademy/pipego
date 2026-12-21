package deepgram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures a Deepgram Aura streaming HTTP TTS processor.
type TTSConfig struct {
	APIKey     string
	Model      string
	SampleRate int
	BaseURL    string
	HTTPClient *http.Client
}

// TTSService synthesizes text into linear16 PCM audio via Deepgram Aura.
type TTSService struct {
	*pipeline.BaseProcessor
	cfg    TTSConfig
	client *http.Client
}

// NewTTSService creates a Deepgram Aura TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.Model == "" {
		cfg.Model = "aura-2-thalia-en"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.deepgram.com/v1"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	s := &TTSService{cfg: cfg, client: client}
	s.BaseProcessor = pipeline.NewBaseProcessor("DeepgramTTSService", s.handleFrame)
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
			_ = s.PushError(context.Background(), "deepgram tts failed", err, false)
		}
	})
	return nil
}

func (s *TTSService) synthesize(ctx context.Context, text string) error {
	payload, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/speak?model=%s&encoding=linear16&sample_rate=%d",
		strings.TrimRight(s.cfg.BaseURL, "/"), s.cfg.Model, s.cfg.SampleRate)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Token "+s.cfg.APIKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("deepgram tts request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("deepgram tts status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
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
