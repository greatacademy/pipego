package aws

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Credentials holds AWS IAM or STS temporary credentials for SigV4 request signing.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Region          string
}

// SignRequest signs an outbound *http.Request using AWS Signature Version 4.
func SignRequest(req *http.Request, payload []byte, creds Credentials, service string, now time.Time) {
	region := creds.Region
	if region == "" {
		region = "us-east-1"
	}
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")

	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	req.Header.Set("Host", req.URL.Host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if creds.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	}

	signedHeadersList := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	if creds.SessionToken != "" {
		signedHeadersList = append(signedHeadersList, "x-amz-security-token")
	}
	sort.Strings(signedHeadersList)

	var canonHeaders strings.Builder
	for _, h := range signedHeadersList {
		var val string
		if h == "host" {
			val = req.URL.Host
		} else {
			val = strings.TrimSpace(req.Header.Get(h))
		}
		canonHeaders.WriteString(h + ":" + val + "\n")
	}
	signedHeaders := strings.Join(signedHeadersList, ";")

	uri := req.URL.EscapedPath()
	if uri == "" {
		uri = "/"
	}
	canonReq := strings.Join([]string{
		req.Method,
		uri,
		canonicalQuery(req.URL.Query()),
		canonHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	canonSum := sha256.Sum256([]byte(canonReq))
	scope := strings.Join([]string{dateStamp, region, service, "aws4_request"}, "/")
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(canonSum[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+creds.SecretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	auth := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		creds.AccessKeyID, scope, signedHeaders, sig)
	req.Header.Set("Authorization", auth)
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func canonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		ek := strings.ReplaceAll(url.QueryEscape(k), "+", "%20")
		for _, v := range vals {
			ev := strings.ReplaceAll(url.QueryEscape(v), "+", "%20")
			parts = append(parts, ek+"="+ev)
		}
	}
	return strings.Join(parts, "&")
}

// BedrockConfig configures an Amazon Bedrock Converse LLM service.
type BedrockConfig struct {
	Credentials Credentials
	ModelID     string
	Endpoint    string
	MaxTokens   int
	Temperature float64
	HTTPClient  *http.Client
}

// BedrockLLMService processes llm.ContextFrames via Amazon Bedrock's Converse API,
// including multi-turn tool-use execution loops and MetricsFrames.
type BedrockLLMService struct {
	*pipeline.BaseProcessor
	cfg BedrockConfig
}

// NewBedrockLLM creates an Amazon Bedrock Converse LLM processor.
func NewBedrockLLM(cfg BedrockConfig) *BedrockLLMService {
	if cfg.Credentials.Region == "" {
		cfg.Credentials.Region = "us-east-1"
	}
	if cfg.ModelID == "" {
		cfg.ModelID = "anthropic.claude-3-5-sonnet-20241022-v2:0"
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", cfg.Credentials.Region)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	s := &BedrockLLMService{cfg: cfg}
	s.BaseProcessor = pipeline.NewBaseProcessor("AWSBedrockLLM", s.handleFrame)
	return s
}

func (s *BedrockLLMService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	cf, ok := frame.(*llm.ContextFrame)
	if !ok || cf.Context == nil {
		return s.PushFrame(ctx, frame, dir)
	}
	return s.runConverseLoop(ctx, cf.Context)
}

func (s *BedrockLLMService) runConverseLoop(ctx context.Context, lctx *llm.Context) error {
	if err := s.PushFrame(ctx, frames.NewLLMFullResponseStartFrame(), pipeline.Downstream); err != nil {
		return err
	}
	defer func() {
		_ = s.PushFrame(ctx, frames.NewLLMFullResponseEndFrame(), pipeline.Downstream)
	}()

	for range 6 {
		start := time.Now()
		resp, err := s.callConverse(ctx, lctx)
		if err != nil {
			return err
		}
		_ = s.PushFrame(ctx, frames.NewMetricsFrame(frames.MetricsData{
			Processor: s.Name(),
			Model:     s.cfg.ModelID,
			Kind:      frames.MetricsKindProcessing,
			Value:     time.Since(start).Seconds(),
			PromptTok: resp.Usage.InputTokens,
			ComplTok:  resp.Usage.OutputTokens,
		}), pipeline.Downstream)

		var toolUses []bedrockToolUse
		var textAcc strings.Builder
		for _, block := range resp.Output.Message.Content {
			if block.Text != "" {
				textAcc.WriteString(block.Text)
				if err := s.PushFrame(ctx, frames.NewLLMTextFrame(block.Text), pipeline.Downstream); err != nil {
					return err
				}
			}
			if block.ToolUse != nil {
				toolUses = append(toolUses, *block.ToolUse)
			}
		}
		if len(toolUses) == 0 {
			return nil
		}

		tcs := make([]llm.ToolCall, len(toolUses))
		for i, tu := range toolUses {
			tcs[i] = llm.ToolCall{ID: tu.ToolUseID, Name: tu.Name, Arguments: tu.Input}
		}
		lctx.AddMessage(llm.Message{
			Role:      llm.RoleAssistant,
			Content:   textAcc.String(),
			ToolCalls: tcs,
		})

		for _, tu := range toolUses {
			_ = s.PushFrame(ctx, frames.NewFunctionCallInProgressFrame(tu.Name, tu.ToolUseID, tu.Input), pipeline.Downstream)
			res, execErr := lctx.InvokeToolCancellable(ctx, tu.ToolUseID, tu.Name, tu.Input)
			if execErr != nil {
				res = "error: " + execErr.Error()
			}
			_ = s.PushFrame(ctx, frames.NewFunctionCallResultFrame(tu.Name, tu.ToolUseID, tu.Input, res, true), pipeline.Downstream)
			lctx.AddMessage(llm.Message{
				Role:       llm.RoleTool,
				ToolCallID: tu.ToolUseID,
				ToolName:   tu.Name,
				Content:    llm.FormatToolResult(res),
			})
		}
	}
	return nil
}

type bedrockToolUse struct {
	ToolUseID string         `json:"toolUseId"`
	Name      string         `json:"name"`
	Input     map[string]any `json:"input"`
}

type bedrockConverseResponse struct {
	Output struct {
		Message struct {
			Role    string `json:"role"`
			Content []struct {
				Text    string          `json:"text,omitempty"`
				ToolUse *bedrockToolUse `json:"toolUse,omitempty"`
			} `json:"content"`
		} `json:"message"`
	} `json:"output"`
	StopReason string `json:"stopReason"`
	Usage      struct {
		InputTokens  int `json:"inputTokens"`
		OutputTokens int `json:"outputTokens"`
	} `json:"usage"`
}

func (s *BedrockLLMService) callConverse(ctx context.Context, lctx *llm.Context) (*bedrockConverseResponse, error) {
	var sysBlocks []map[string]any
	var msgs []map[string]any

	for _, m := range lctx.Messages() {
		switch m.Role {
		case llm.RoleSystem:
			if strings.TrimSpace(m.Content) != "" {
				sysBlocks = append(sysBlocks, map[string]any{"text": m.Content})
			}
		case llm.RoleUser:
			msgs = append(msgs, map[string]any{
				"role":    "user",
				"content": []map[string]any{{"text": m.Content}},
			})
		case llm.RoleAssistant:
			var blocks []map[string]any
			if m.Content != "" {
				blocks = append(blocks, map[string]any{"text": m.Content})
			}
			for _, tc := range m.ToolCalls {
				input := tc.Arguments
				if input == nil {
					input = map[string]any{}
				}
				blocks = append(blocks, map[string]any{
					"toolUse": map[string]any{
						"toolUseId": tc.ID,
						"name":      tc.Name,
						"input":     input,
					},
				})
			}
			if len(blocks) > 0 {
				msgs = append(msgs, map[string]any{"role": "assistant", "content": blocks})
			}
		case llm.RoleTool:
			msgs = append(msgs, map[string]any{
				"role": "user",
				"content": []map[string]any{{
					"toolResult": map[string]any{
						"toolUseId": m.ToolCallID,
						"content":   []map[string]any{{"text": m.Content}},
					},
				}},
			})
		}
	}

	reqMap := map[string]any{"messages": msgs}
	if len(sysBlocks) > 0 {
		reqMap["system"] = sysBlocks
	}
	infCfg := map[string]any{}
	if s.cfg.MaxTokens > 0 {
		infCfg["maxTokens"] = s.cfg.MaxTokens
	}
	if s.cfg.Temperature > 0 {
		infCfg["temperature"] = s.cfg.Temperature
	}
	if len(infCfg) > 0 {
		reqMap["inferenceConfig"] = infCfg
	}
	schemas := lctx.ToolSchemas()
	if len(schemas) > 0 {
		var specs []map[string]any
		for _, t := range schemas {
			specs = append(specs, map[string]any{
				"toolSpec": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"inputSchema": map[string]any{"json": t.Parameters},
				},
			})
		}
		reqMap["toolConfig"] = map[string]any{"tools": specs}
	}

	body, err := json.Marshal(reqMap)
	if err != nil {
		return nil, fmt.Errorf("marshal bedrock converse: %w", err)
	}
	endpoint := strings.TrimRight(s.cfg.Endpoint, "/") + "/model/" + url.PathEscape(s.cfg.ModelID) + "/converse"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build bedrock request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	SignRequest(req, body, s.cfg.Credentials, "bedrock", time.Now())

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bedrock converse request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("bedrock converse status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var parsed bedrockConverseResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode bedrock converse: %w", err)
	}
	return &parsed, nil
}

// PollyConfig configures an Amazon Polly PCM streaming TTS service.
type PollyConfig struct {
	Credentials Credentials
	VoiceID     string
	Engine      string // "neural", "generative", "standard"
	Language    string
	SampleRate  int
	Endpoint    string
	HTTPClient  *http.Client
}

// NewPollyTTS creates a sentence-segmented Amazon Polly TTS service backed by llm.BaseTTSService.
func NewPollyTTS(cfg PollyConfig, opts ...llm.BaseTTSOption) *llm.BaseTTSService {
	if cfg.Credentials.Region == "" {
		cfg.Credentials.Region = "us-east-1"
	}
	if cfg.VoiceID == "" {
		cfg.VoiceID = "Joanna"
	}
	if cfg.Engine == "" {
		cfg.Engine = "neural"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = fmt.Sprintf("https://polly.%s.amazonaws.com", cfg.Credentials.Region)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}

	return llm.NewBaseTTSService("AWSPollyTTS", cfg.Engine, cfg.SampleRate, func(ctx context.Context, text string, emit func([]byte) error) error {
		payload := map[string]any{
			"Engine":       cfg.Engine,
			"OutputFormat": "pcm",
			"SampleRate":   strconv.Itoa(cfg.SampleRate),
			"Text":         text,
			"VoiceId":      cfg.VoiceID,
		}
		if cfg.Language != "" {
			payload["LanguageCode"] = cfg.Language
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal polly request: %w", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.Endpoint, "/")+"/v1/speech", bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("build polly request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		SignRequest(req, body, cfg.Credentials, "polly", time.Now())

		resp, err := cfg.HTTPClient.Do(req)
		if err != nil {
			return fmt.Errorf("polly speech request: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return fmt.Errorf("polly status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		return emit(raw)
	}, opts...)
}

// TranscribeConfig configures an Amazon Transcribe segmented STT service.
type TranscribeConfig struct {
	Credentials Credentials
	Language    string
	SampleRate  int
	Endpoint    string
	HTTPClient  *http.Client
}

// TranscribeSTTService buffers user speech turns between UserStartedSpeakingFrame and
// UserStoppedSpeakingFrame (via audio.SpeechSegmentBuffer) and transcribes PCM segments
// against an AWS SigV4-signed Amazon Transcribe HTTP/proxy endpoint.
type TranscribeSTTService struct {
	*pipeline.BaseProcessor
	cfg TranscribeConfig
	seg *audio.SpeechSegmentBuffer

	mu     sync.Mutex
	lastSR int
}

// NewTranscribeSTT creates an Amazon Transcribe STT processor.
func NewTranscribeSTT(cfg TranscribeConfig) *TranscribeSTTService {
	if cfg.Credentials.Region == "" {
		cfg.Credentials.Region = "us-east-1"
	}
	if cfg.Language == "" {
		cfg.Language = "en-US"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = fmt.Sprintf("https://transcribestreaming.%s.amazonaws.com", cfg.Credentials.Region)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	s := &TranscribeSTTService{
		cfg:    cfg,
		seg:    audio.NewSpeechSegmentBuffer(cfg.SampleRate, 150*time.Millisecond),
		lastSR: cfg.SampleRate,
	}
	s.BaseProcessor = pipeline.NewBaseProcessor("AWSTranscribeSTT", s.handleFrame)
	return s
}

func (s *TranscribeSTTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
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
			text, err := s.transcribeSegment(ctx, pcm, sr)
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

func (s *TranscribeSTTService) transcribeSegment(ctx context.Context, pcm []byte, sampleRate int) (string, error) {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	urlStr := fmt.Sprintf("%s/stream-transcription?language-code=%s&media-encoding=pcm&sample-rate=%d",
		strings.TrimRight(s.cfg.Endpoint, "/"), url.QueryEscape(s.cfg.Language), sampleRate)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, urlStr, bytes.NewReader(pcm))
	if err != nil {
		return "", fmt.Errorf("build transcribe request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	SignRequest(req, pcm, s.cfg.Credentials, "transcribe", time.Now())

	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("aws transcribe request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("aws transcribe status %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var out struct {
		Transcript string `json:"transcript"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode transcribe response: %w", err)
	}
	return out.Transcript, nil
}
