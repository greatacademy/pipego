package smartturn

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/turns"
)

// HTTPConfig configures a remote HTTPSmartTurnAnalyzer (compatible with Pipecat's
// HTTPSmartTurnAnalyzer / Fal SmartTurn v3 inference endpoints).
type HTTPConfig struct {
	Endpoint   string
	APIKey     string
	Headers    map[string]string
	Threshold  float64
	Resampler  audio.Resampler
	HTTPClient *http.Client
}

// HTTPAnalyzer implements turns.TurnAnalyzer against a remote HTTP SmartTurn endpoint.
type HTTPAnalyzer struct {
	cfg HTTPConfig

	mu  sync.Mutex
	pcm []byte // 16kHz mono PCM16 trailing 8s buffer
}

// NewHTTPAnalyzer creates an HTTPAnalyzer for remote SmartTurn v3 inference.
func NewHTTPAnalyzer(cfg HTTPConfig) *HTTPAnalyzer {
	if cfg.Threshold <= 0 {
		cfg.Threshold = 0.5
	}
	if cfg.Resampler == nil {
		cfg.Resampler = audio.LinearResampler{}
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &HTTPAnalyzer{cfg: cfg}
}

// AppendAudio resamples pcm to 16kHz if needed and retains the trailing 8 seconds.
func (a *HTTPAnalyzer) AppendAudio(pcm []byte, sampleRate int) {
	if len(pcm) == 0 {
		return
	}
	if sampleRate > 0 && sampleRate != stSampleRate {
		resampled, err := a.cfg.Resampler.Resample(pcm, sampleRate, stSampleRate)
		if err != nil {
			return
		}
		pcm = resampled
	}
	const maxBytes = stMaxSamples * 2
	a.mu.Lock()
	defer a.mu.Unlock()
	a.pcm = append(a.pcm, pcm...)
	if len(a.pcm) > maxBytes {
		a.pcm = append([]byte(nil), a.pcm[len(a.pcm)-maxBytes:]...)
	}
}

// Reset clears the buffered utterance audio.
func (a *HTTPAnalyzer) Reset() {
	a.mu.Lock()
	a.pcm = a.pcm[:0]
	a.mu.Unlock()
}

// PredictEndOfTurn posts the buffered 16kHz WAV audio to the remote SmartTurn endpoint.
func (a *HTTPAnalyzer) PredictEndOfTurn(ctx context.Context) (turns.TurnPrediction, error) {
	a.mu.Lock()
	rawPCM := append([]byte(nil), a.pcm...)
	a.mu.Unlock()

	wav := audio.EncodeWAV(rawPCM, stSampleRate, 1)
	payload, err := json.Marshal(map[string]any{
		"audio_base64": base64.StdEncoding.EncodeToString(wav),
		"sample_rate":  stSampleRate,
	})
	if err != nil {
		return turns.TurnPrediction{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return turns.TurnPrediction{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if a.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+a.cfg.APIKey)
	}
	for k, v := range a.cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := a.cfg.HTTPClient.Do(req)
	if err != nil {
		return turns.TurnPrediction{}, fmt.Errorf("http smartturn request: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return turns.TurnPrediction{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return turns.TurnPrediction{}, fmt.Errorf("http smartturn status %d: %s", resp.StatusCode, string(body))
	}

	var parsed struct {
		Prediction  *int    `json:"prediction"`
		Complete    *bool   `json:"complete"`
		Probability float64 `json:"probability"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return turns.TurnPrediction{}, fmt.Errorf("http smartturn decode: %w", err)
	}
	complete := parsed.Probability >= a.cfg.Threshold
	if parsed.Complete != nil {
		complete = *parsed.Complete
	} else if parsed.Prediction != nil {
		complete = *parsed.Prediction == 1
	}
	return turns.TurnPrediction{
		Complete:    complete,
		Probability: parsed.Probability,
	}, nil
}

var _ turns.TurnAnalyzer = (*HTTPAnalyzer)(nil)
