package google

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/greatacademy/pipego/llm"
)

// TTSConfig configures a Google Cloud Text-to-Speech processor (including Chirp 3 HD voices).
type TTSConfig struct {
	CloudCredentials

	// Location selects the Google Cloud regional endpoint ("global" by default;
	// non-global values target https://{location}-texttospeech.googleapis.com).
	Location string
	// Voice is the Google Cloud voice name, e.g. "cmn-CN-Chirp3-HD-Aoede".
	Voice string
	// Language is the BCP-47 language code, e.g. "cmn-CN" or "en-US".
	// When empty, it is inferred from the prefix of Voice.
	Language string
	// SampleRate is the output LINEAR16 PCM sample rate in Hz (default 24000).
	SampleRate int
	// SpeakingRate optionally sets the speech rate (0.25 to 2.0 when > 0).
	SpeakingRate float64
	// BaseURL optionally overrides the Text-to-Speech API root URL (for tests/proxies).
	BaseURL string
	// HTTPClient optionally overrides the HTTP client used for synthesis requests.
	HTTPClient *http.Client
	// ExpressionAdapter optionally adapts expressive tags before synthesis.
	ExpressionAdapter *llm.ExpressionAdapter
	// TextTransform optionally transforms each sentence before synthesis.
	TextTransform func(string) string
	// Options passes additional llm.BaseTTSOptions (e.g. caching).
	Options []llm.BaseTTSOption
}

// TTSService synthesizes text into LINEAR16 PCM audio via Google Cloud
// Text-to-Speech using llm.BaseTTSService for sentence aggregation, text
// transformation, and interruption-aware cancellation.
type TTSService struct {
	*llm.BaseTTSService
	cfg      TTSConfig
	endpoint string
	client   *http.Client
	tokens   *cloudTokenProvider
}

// NewTTSService creates a Google Cloud TTSService processor.
func NewTTSService(cfg TTSConfig) (*TTSService, error) {
	if cfg.Location == "" {
		cfg.Location = "global"
	}
	if cfg.Voice == "" {
		cfg.Voice = "en-US-Chirp3-HD-Charon"
	}
	if cfg.Language == "" {
		cfg.Language = inferLanguageFromVoice(cfg.Voice)
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	tokens, err := newCloudTokenProvider(cfg.CloudCredentials)
	if err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	endpoint := strings.TrimRight(cfg.BaseURL, "/")
	if endpoint == "" {
		if cfg.Location == "global" {
			endpoint = "https://texttospeech.googleapis.com"
		} else {
			endpoint = fmt.Sprintf("https://%s-texttospeech.googleapis.com", cfg.Location)
		}
	}

	s := &TTSService{
		cfg:      cfg,
		endpoint: endpoint,
		client:   client,
		tokens:   tokens,
	}

	opts := make([]llm.BaseTTSOption, 0, len(cfg.Options)+2)
	if cfg.ExpressionAdapter != nil {
		opts = append(opts, llm.WithTTSExpressionAdapter(cfg.ExpressionAdapter))
	}
	if cfg.TextTransform != nil {
		opts = append(opts, llm.WithTTSTextTransform(cfg.TextTransform))
	}
	opts = append(opts, cfg.Options...)

	s.BaseTTSService = llm.NewBaseTTSService("GoogleTTSService", cfg.Voice, cfg.SampleRate, s.synthesize, opts...)
	return s, nil
}

// EndpointURL returns the resolved Google Cloud Text-to-Speech synthesize URL.
func (s *TTSService) EndpointURL() string {
	return s.endpoint + "/v1/text:synthesize"
}

func inferLanguageFromVoice(voice string) string {
	parts := strings.Split(voice, "-")
	if len(parts) >= 2 && parts[0] != "" && parts[1] != "" {
		return parts[0] + "-" + parts[1]
	}
	return "en-US"
}

func (s *TTSService) synthesize(ctx context.Context, text string, emit func([]byte) error) error {
	tok, err := s.tokens.Token(ctx)
	if err != nil {
		return fmt.Errorf("google tts auth: %w", err)
	}

	audioCfg := map[string]any{
		"audioEncoding":   "LINEAR16",
		"sampleRateHertz": s.cfg.SampleRate,
	}
	if s.cfg.SpeakingRate > 0 {
		audioCfg["speakingRate"] = s.cfg.SpeakingRate
	}

	body, err := json.Marshal(map[string]any{
		"input": map[string]string{
			"text": text,
		},
		"voice": map[string]string{
			"languageCode": s.cfg.Language,
			"name":         s.cfg.Voice,
		},
		"audioConfig": audioCfg,
	})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.EndpointURL(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("google tts request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("google tts status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var parsed struct {
		AudioContent string `json:"audioContent"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return fmt.Errorf("decode google tts response: %w", err)
	}
	if parsed.AudioContent == "" {
		return nil
	}

	raw, err := base64.StdEncoding.DecodeString(parsed.AudioContent)
	if err != nil {
		return fmt.Errorf("decode google tts audioContent: %w", err)
	}
	// Google Cloud TTS LINEAR16 prepends a 44-byte RIFF/WAV header.
	if len(raw) > 44 && bytes.HasPrefix(raw, []byte("RIFF")) {
		raw = raw[44:]
	}

	const chunkSize = 4096
	for off := 0; off < len(raw); off += chunkSize {
		end := min(off+chunkSize, len(raw))
		chunk := make([]byte, end-off)
		copy(chunk, raw[off:end])
		if err := emit(chunk); err != nil {
			return err
		}
	}
	return nil
}
