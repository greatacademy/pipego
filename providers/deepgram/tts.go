package deepgram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/greatacademy/pipego/llm"
)

// TTSConfig configures a Deepgram Aura streaming HTTP TTS processor.
type TTSConfig struct {
	APIKey            string
	Model             string
	SampleRate        int
	BaseURL           string
	HTTPClient        *http.Client
	ExpressionAdapter *llm.ExpressionAdapter
	TextTransform     func(string) string
	Options           []llm.BaseTTSOption
}

// TTSService synthesizes text into linear16 PCM audio via Deepgram Aura using
// llm.BaseTTSService for sentence aggregation, text transformation, and
// interruption-aware cancellation.
type TTSService struct {
	*llm.BaseTTSService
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

	opts := make([]llm.BaseTTSOption, 0, len(cfg.Options)+2)
	if cfg.ExpressionAdapter != nil {
		opts = append(opts, llm.WithTTSExpressionAdapter(cfg.ExpressionAdapter))
	}
	if cfg.TextTransform != nil {
		opts = append(opts, llm.WithTTSTextTransform(cfg.TextTransform))
	}
	opts = append(opts, cfg.Options...)

	s.BaseTTSService = llm.NewBaseTTSService("DeepgramTTSService", cfg.Model, cfg.SampleRate, s.synthesize, opts...)
	return s
}

func (s *TTSService) synthesize(ctx context.Context, text string, emit func([]byte) error) error {
	payload, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return err
	}
	q := url.Values{}
	q.Set("model", s.cfg.Model)
	q.Set("encoding", "linear16")
	q.Set("sample_rate", strconv.Itoa(s.cfg.SampleRate))
	endpoint := strings.TrimRight(s.cfg.BaseURL, "/") + "/speak?" + q.Encode()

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
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("deepgram tts status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if err := emit(chunk); err != nil {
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
