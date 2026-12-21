package azure

import (
	"bytes"
	"context"
	"fmt"
	"html"
	"io"
	"net/http"
	"strings"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TTSConfig configures an Azure Speech SSML REST streaming TTS processor.
type TTSConfig struct {
	APIKey     string
	Region     string
	Voice      string
	Language   string
	SampleRate int
	Endpoint   string
	HTTPClient *http.Client
}

// TTSService synthesizes speech via Azure Speech REST API (SSML -> raw PCM16).
type TTSService struct {
	*pipeline.BaseProcessor
	cfg    TTSConfig
	client *http.Client
}

// NewTTSService creates an Azure Speech TTSService processor.
func NewTTSService(cfg TTSConfig) *TTSService {
	if cfg.Region == "" {
		cfg.Region = "eastus"
	}
	if cfg.Voice == "" {
		cfg.Voice = "en-US-JennyNeural"
	}
	if cfg.Language == "" {
		cfg.Language = "en-US"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = fmt.Sprintf("https://%s.tts.speech.microsoft.com/cognitiveservices/v1", cfg.Region)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	s := &TTSService{cfg: cfg, client: hc}
	s.BaseProcessor = pipeline.NewBaseProcessor("AzureTTSService", s.handleFrame)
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
			_ = s.PushError(context.Background(), "azure tts failed", err, false)
		}
	})
	return nil
}

func (s *TTSService) synthesize(ctx context.Context, text string) error {
	ssml := fmt.Sprintf(
		`<speak version="1.0" xml:lang="%s"><voice name="%s">%s</voice></speak>`,
		html.EscapeString(s.cfg.Language),
		html.EscapeString(s.cfg.Voice),
		html.EscapeString(text),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.Endpoint, bytes.NewBufferString(ssml))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/ssml+xml")
	req.Header.Set("X-Microsoft-OutputFormat", fmt.Sprintf("raw-%dkhz-16bit-mono-pcm", s.cfg.SampleRate/1000))
	if s.cfg.APIKey != "" {
		req.Header.Set("Ocp-Apim-Subscription-Key", s.cfg.APIKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("azure tts request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("azure tts status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	_ = s.PushFrame(ctx, frames.NewTTSStartedFrame(""), pipeline.Downstream)
	defer func() {
		_ = s.PushFrame(ctx, frames.NewTTSStoppedFrame(""), pipeline.Downstream)
	}()

	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			if err := s.PushFrame(ctx, frames.NewTTSAudioRawFrame(cp, s.cfg.SampleRate, 1), pipeline.Downstream); err != nil {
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
