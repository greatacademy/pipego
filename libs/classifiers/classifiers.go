package classifiers

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Decision captures the structured output of a conversational or turn-decision classifier.
type Decision struct {
	Provider      string         `json:"provider,omitempty"`
	Label         string         `json:"label"`
	Confidence    float64        `json:"confidence"`
	EndOfTurn     bool           `json:"end_of_turn"`
	ShouldRespond bool           `json:"should_respond"`
	Tone          string         `json:"tone,omitempty"`
	VoiceCue      string         `json:"voice_cue,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
}

// Input bundles text and/or PCM16 audio context passed to a Classifier.
type Input struct {
	Text       string
	History    []string
	AudioPCM16 []byte
	SampleRate int
}

// Classifier evaluates conversational text and/or audio to produce a Decision.
type Classifier interface {
	Name() string
	Classify(ctx context.Context, in Input) (Decision, error)
}

// Processor runs a Classifier on inbound TranscriptionFrames (and buffers recent
// InputAudioRawFrames for multimodal/acoustic classifiers), emitting PerceptionFrames
// downstream and invoking an optional onDecision callback.
type Processor struct {
	*pipeline.BaseProcessor
	classifier Classifier
	onDecision func(ctx context.Context, d Decision)

	audioBuf   []byte
	sampleRate int
	history    []string
}

// NewProcessor wraps classifier into a pipeline Processor.
func NewProcessor(classifier Classifier, onDecision func(ctx context.Context, d Decision)) *Processor {
	name := "ClassifierProcessor"
	if classifier != nil && classifier.Name() != "" {
		name = classifier.Name() + "Processor"
	}
	p := &Processor{
		classifier: classifier,
		onDecision: onDecision,
		sampleRate: 16000,
	}
	p.BaseProcessor = pipeline.NewBaseProcessor(name, p.handleFrame)
	return p
}

func (p *Processor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream || p.classifier == nil {
		return p.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InputAudioRawFrame:
		if f.SampleRate > 0 {
			p.sampleRate = f.SampleRate
		}
		maxBytes := p.sampleRate * 2 * 4 // retain trailing 4s of audio
		p.audioBuf = append(p.audioBuf, f.Audio...)
		if len(p.audioBuf) > maxBytes {
			p.audioBuf = append([]byte(nil), p.audioBuf[len(p.audioBuf)-maxBytes:]...)
		}
		return p.PushFrame(ctx, frame, dir)

	case *frames.TranscriptionFrame:
		if err := p.PushFrame(ctx, frame, dir); err != nil {
			return err
		}
		if strings.TrimSpace(f.Text) == "" {
			return nil
		}
		p.history = append(p.history, f.Text)
		if len(p.history) > 16 {
			p.history = p.history[len(p.history)-16:]
		}
		dec, err := p.classifier.Classify(ctx, Input{
			Text:       f.Text,
			History:    append([]string(nil), p.history...),
			AudioPCM16: append([]byte(nil), p.audioBuf...),
			SampleRate: p.sampleRate,
		})
		p.audioBuf = p.audioBuf[:0]
		if err != nil {
			return p.PushError(ctx, "classifier failed", err, false)
		}
		if p.onDecision != nil {
			p.onDecision(ctx, dec)
		}
		pf := frames.NewPerceptionFrame(dec.Tone, dec.VoiceCue, dec.Label, dec.Confidence)
		pf.Decision = dec.Label
		pf.Attributes = dec.Metadata
		return p.PushFrame(ctx, pf, pipeline.Downstream)

	default:
		return p.PushFrame(ctx, frame, dir)
	}
}

// LLMCompleteFunc runs a single prompt against an LLM and returns raw text.
type LLMCompleteFunc func(ctx context.Context, systemPrompt, userPrompt string) (string, error)

// LLMClassifier classifies conversational turns into one of Labels using an LLM completion callback.
type LLMClassifier struct {
	name         string
	systemPrompt string
	labels       []string
	complete     LLMCompleteFunc
}

// NewLLMClassifier creates an LLMClassifier constrained to labels.
func NewLLMClassifier(name, systemPrompt string, labels []string, complete LLMCompleteFunc) *LLMClassifier {
	if name == "" {
		name = "LLMClassifier"
	}
	return &LLMClassifier{
		name:         name,
		systemPrompt: systemPrompt,
		labels:       append([]string(nil), labels...),
		complete:     complete,
	}
}

// Name returns the classifier identifier.
func (c *LLMClassifier) Name() string { return c.name }

// Classify runs the LLM completion and matches either JSON `{"label":...,"confidence":...}` or raw label tokens.
func (c *LLMClassifier) Classify(ctx context.Context, in Input) (Decision, error) {
	if c.complete == nil {
		return Decision{}, errors.New("LLMClassifier complete func is nil")
	}
	sys := c.systemPrompt
	if sys == "" && len(c.labels) > 0 {
		sys = "Classify the user utterance into one of: " + strings.Join(c.labels, ", ")
	}
	raw, err := c.complete(ctx, sys, in.Text)
	if err != nil {
		return Decision{}, err
	}
	trimmed := strings.TrimSpace(raw)
	var parsed Decision
	if strings.HasPrefix(trimmed, "{") && json.Unmarshal([]byte(trimmed), &parsed) == nil && parsed.Label != "" {
		parsed.Provider = c.name
		if parsed.Confidence <= 0 {
			parsed.Confidence = 0.9
		}
		return parsed, nil
	}
	lower := strings.ToLower(trimmed)
	for _, lbl := range c.labels {
		if strings.EqualFold(trimmed, lbl) || strings.Contains(lower, strings.ToLower(lbl)) {
			eot := strings.EqualFold(lbl, "complete") || strings.EqualFold(lbl, "end_of_turn") || strings.EqualFold(lbl, "respond")
			return Decision{
				Provider:      c.name,
				Label:         lbl,
				Confidence:    0.85,
				EndOfTurn:     eot,
				ShouldRespond: eot,
			}, nil
		}
	}
	return Decision{
		Provider:   c.name,
		Label:      trimmed,
		Confidence: 0.5,
	}, nil
}

// ToneClassifier classifies conversational tone from lexical cues and punctuation
// (mirroring Pipecat's classifiers/tone/).
type ToneClassifier struct{}

// NewToneClassifier creates a fast local ToneClassifier.
func NewToneClassifier() ToneClassifier { return ToneClassifier{} }

// Name returns "ToneClassifier".
func (ToneClassifier) Name() string { return "ToneClassifier" }

// Classify detects questioning, excited, urgent, frustrated, hesitant, or neutral tone.
func (ToneClassifier) Classify(_ context.Context, in Input) (Decision, error) {
	text := strings.TrimSpace(in.Text)
	lower := strings.ToLower(text)
	tone := "neutral"
	conf := 0.75
	eot := true

	switch {
	case strings.HasSuffix(text, "...") || strings.HasSuffix(lower, " um") || strings.HasSuffix(lower, " uh") || strings.HasSuffix(lower, " and") || strings.HasSuffix(lower, " because"):
		tone = "hesitant"
		conf = 0.85
		eot = false
	case strings.Contains(lower, "urgent") || strings.Contains(lower, "immediately") || strings.Contains(lower, "emergency") || strings.Contains(lower, "help!"):
		tone = "urgent"
		conf = 0.9
	case strings.Contains(lower, "terrible") || strings.Contains(lower, "broken") || strings.Contains(lower, "angry") || strings.Contains(lower, "frustrated"):
		tone = "frustrated"
		conf = 0.85
	case strings.HasSuffix(text, "!") || strings.Contains(lower, "awesome") || strings.Contains(lower, "amazing") || strings.Contains(lower, "great!"):
		tone = "excited"
		conf = 0.85
	case strings.HasSuffix(text, "?"):
		tone = "questioning"
		conf = 0.88
	}

	return Decision{
		Provider:      "tone",
		Label:         tone,
		Tone:          tone,
		Confidence:    conf,
		EndOfTurn:     eot,
		ShouldRespond: eot,
	}, nil
}

// VoiceClassifier analyzes raw PCM16 acoustic prosody (RMS energy, dBFS, zero-crossing rate,
// and active-frame ratio) to classify vocal delivery (`whisper`, `energetic`, `calm`, `silent`),
// mirroring Pipecat's classifiers/voice/.
type VoiceClassifier struct{}

// NewVoiceClassifier creates a local acoustic VoiceClassifier.
func NewVoiceClassifier() VoiceClassifier { return VoiceClassifier{} }

// Name returns "VoiceClassifier".
func (VoiceClassifier) Name() string { return "VoiceClassifier" }

// Classify inspects PCM16 audio features and returns a vocal delivery Decision.
func (VoiceClassifier) Classify(_ context.Context, in Input) (Decision, error) {
	n := len(in.AudioPCM16) / 2
	if n == 0 {
		return Decision{Provider: "voice", Label: "silent", VoiceCue: "silent", Confidence: 1.0}, nil
	}
	rms := audio.RMSVolume(in.AudioPCM16)
	dbfs := audio.VolumeDBFS(in.AudioPCM16)

	var crossings int
	prev := int16(binary.LittleEndian.Uint16(in.AudioPCM16[:2]))
	for i := 1; i < n; i++ {
		cur := int16(binary.LittleEndian.Uint16(in.AudioPCM16[i*2:]))
		if (prev >= 0 && cur < 0) || (prev < 0 && cur >= 0) {
			crossings++
		}
		prev = cur
	}
	zcr := float64(crossings) / float64(max(1, n-1))

	cue := "calm"
	conf := 0.8
	switch {
	case rms < 0.005:
		cue = "silent"
		conf = 0.95
	case rms < 0.04:
		cue = "whisper"
		conf = 0.82
	case rms > 0.22 || (rms > 0.14 && zcr > 0.12):
		cue = "energetic"
		conf = math.Min(0.98, 0.75+rms)
	}

	return Decision{
		Provider:   "voice",
		Label:      cue,
		VoiceCue:   cue,
		Confidence: conf,
		Metadata: map[string]any{
			"rms":  rms,
			"dbfs": dbfs,
			"zcr":  zcr,
		},
	}, nil
}

// HTTPDecisionConfig configures an external cloud/edge turn & response decision classifier
// (OpenAI Decisions, Google Decisions, Cloudflare Clef, Hume Audio Decisions,
// NVIDIA Nemotron Decision, Zoom Decisions, TypeSafe JEV).
type HTTPDecisionConfig struct {
	Provider   string
	Endpoint   string
	APIKey     string
	Model      string
	SendAudio  bool
	Threshold  float64
	Headers    map[string]string
	HTTPClient *http.Client
}

// HTTPDecisionClassifier invokes an external turn/conversational decision service over HTTP JSON.
type HTTPDecisionClassifier struct {
	cfg HTTPDecisionConfig
}

// NewHTTPDecisionClassifier creates an HTTPDecisionClassifier for cfg.
func NewHTTPDecisionClassifier(cfg HTTPDecisionConfig) *HTTPDecisionClassifier {
	if cfg.Provider == "" {
		cfg.Provider = "http-decision"
	}
	if cfg.Threshold <= 0 {
		cfg.Threshold = 0.5
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &HTTPDecisionClassifier{cfg: cfg}
}

// Name returns the configured provider name.
func (c *HTTPDecisionClassifier) Name() string { return c.cfg.Provider }

// Classify sends text, conversation history, and optional base64 WAV audio to the provider endpoint.
func (c *HTTPDecisionClassifier) Classify(ctx context.Context, in Input) (Decision, error) {
	bodyMap := map[string]any{
		"provider": c.cfg.Provider,
		"text":     in.Text,
		"history":  in.History,
	}
	if c.cfg.Model != "" {
		bodyMap["model"] = c.cfg.Model
	}
	if c.cfg.SendAudio && len(in.AudioPCM16) > 0 {
		sr := in.SampleRate
		if sr <= 0 {
			sr = 16000
		}
		wav := audio.EncodeWAV(in.AudioPCM16, sr, 1)
		bodyMap["audio_base64"] = base64.StdEncoding.EncodeToString(wav)
		bodyMap["sample_rate"] = sr
	}

	payload, err := json.Marshal(bodyMap)
	if err != nil {
		return Decision{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return Decision{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	for k, v := range c.cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := c.cfg.HTTPClient.Do(req)
	if err != nil {
		return Decision{}, fmt.Errorf("%s classify: %w", c.cfg.Provider, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return Decision{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Decision{}, fmt.Errorf("%s status %d: %s", c.cfg.Provider, resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var wire struct {
		Label         string         `json:"label"`
		Decision      string         `json:"decision"`
		Confidence    *float64       `json:"confidence"`
		Probability   *float64       `json:"probability"`
		EndOfTurn     *bool          `json:"end_of_turn"`
		ShouldRespond *bool          `json:"should_respond"`
		Tone          string         `json:"tone"`
		Emotion       string         `json:"emotion"`
		Metadata      map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return Decision{}, fmt.Errorf("%s decode: %w", c.cfg.Provider, err)
	}
	lbl := wire.Label
	if lbl == "" {
		lbl = wire.Decision
	}
	conf := 0.0
	if wire.Confidence != nil {
		conf = *wire.Confidence
	} else if wire.Probability != nil {
		conf = *wire.Probability
	}
	eot := conf >= c.cfg.Threshold
	if wire.EndOfTurn != nil {
		eot = *wire.EndOfTurn
	}
	respond := eot
	if wire.ShouldRespond != nil {
		respond = *wire.ShouldRespond
	}
	tone := wire.Tone
	if tone == "" {
		tone = wire.Emotion
	}
	if lbl == "" {
		if eot {
			lbl = "end_of_turn"
		} else {
			lbl = "hold"
		}
	}
	return Decision{
		Provider:      c.cfg.Provider,
		Label:         lbl,
		Confidence:    conf,
		EndOfTurn:     eot,
		ShouldRespond: respond,
		Tone:          tone,
		Metadata:      wire.Metadata,
	}, nil
}

// Provider-specific constructors mirroring Pipecat's classifiers/ catalog.

// NewOpenAIDecisionsClassifier creates a turn/response decision classifier for OpenAI Decisions.
func NewOpenAIDecisionsClassifier(endpoint, apiKey, model string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "openai-decisions", Endpoint: endpoint, APIKey: apiKey, Model: model, HTTPClient: client})
}

// NewGoogleDecisionsClassifier creates a turn/response decision classifier for Google Decisions.
func NewGoogleDecisionsClassifier(endpoint, apiKey, model string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "google-decisions", Endpoint: endpoint, APIKey: apiKey, Model: model, HTTPClient: client})
}

// NewCloudflareClefClassifier creates an audio/turn decision classifier for Cloudflare Clef.
func NewCloudflareClefClassifier(endpoint, apiKey string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "cloudflare-clef", Endpoint: endpoint, APIKey: apiKey, SendAudio: true, HTTPClient: client})
}

// NewHumeAudioDecisionsClassifier creates a paralinguistic audio decision classifier for Hume AI.
func NewHumeAudioDecisionsClassifier(endpoint, apiKey string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "hume-audio-decisions", Endpoint: endpoint, APIKey: apiKey, SendAudio: true, HTTPClient: client})
}

// NewNVIDIANemotronDecisionClassifier creates a turn decision classifier for NVIDIA Nemotron.
func NewNVIDIANemotronDecisionClassifier(endpoint, apiKey, model string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "nvidia-nemotron-decision", Endpoint: endpoint, APIKey: apiKey, Model: model, HTTPClient: client})
}

// NewZoomDecisionsClassifier creates a meeting/turn decision classifier for Zoom AI Decisions.
func NewZoomDecisionsClassifier(endpoint, apiKey string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "zoom-decisions", Endpoint: endpoint, APIKey: apiKey, SendAudio: true, HTTPClient: client})
}

// NewTypeSafeJEVClassifier creates a Joint Endpointing & Verification (JEV) classifier.
func NewTypeSafeJEVClassifier(endpoint, apiKey string, client *http.Client) *HTTPDecisionClassifier {
	return NewHTTPDecisionClassifier(HTTPDecisionConfig{Provider: "typesafe-jev", Endpoint: endpoint, APIKey: apiKey, SendAudio: true, HTTPClient: client})
}
