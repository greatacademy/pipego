package google

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

const (
	googleSpeechV2StreamingPath = "/google.cloud.speech.v2.Speech/StreamingRecognize"
	defaultGoogleStreamLimit    = 4*time.Minute + 30*time.Second
	defaultGooglePhraseBoost    = 15.0
)

// STTConfig configures a Google Cloud Speech-to-Text v2 bidirectional gRPC
// streaming processor (`google.cloud.speech.v2.Speech/StreamingRecognize`).
type STTConfig struct {
	CloudCredentials

	// ProjectID is the Google Cloud project ID. When empty, it is inferred from
	// the Service Account JSON `project_id` field.
	ProjectID string
	// Location selects the recognizer location and regional endpoint (default "global").
	Location string
	// Model selects the Speech v2 model (default "latest_long").
	Model string
	// Languages lists BCP-47 recognition language codes (default ["en-US"]).
	Languages []string
	// PhraseSets supplies adaptation hints. Entries starting with "projects/" are
	// sent as PhraseSet resource references; all other entries are grouped into an
	// inline PhraseSet with PhraseBoost.
	PhraseSets []string
	// PhraseBoost sets the boost applied to inline phrases in PhraseSets (default 15.0).
	PhraseBoost float32
	// SampleRate is the input LINEAR16 PCM sample rate in Hz (default 16000).
	SampleRate int
	// EnableAutomaticPunctuation controls automatic punctuation (default true when nil).
	EnableAutomaticPunctuation *bool
	// EnableInterimResults controls InterimTranscriptionFrame emission (default true when nil).
	EnableInterimResults *bool
	// StreamLimit rotates the gRPC stream before Google's 5-minute streaming limit.
	StreamLimit time.Duration
	// Endpoint optionally overrides the gRPC host URL (e.g. "https://127.0.0.1:8443").
	Endpoint string
	// HTTPClient optionally overrides the HTTP/2 client used for gRPC streaming.
	HTTPClient *http.Client
	// ReconnectBackoff controls retry backoff after stream failures.
	ReconnectBackoff time.Duration
}

// STTService streams PCM16 audio to Google Cloud Speech-to-Text v2 over
// bidirectional HTTP/2 gRPC (`StreamingRecognize`) without requiring heavy
// external GCP client SDKs, emitting InterimTranscriptionFrame and
// TranscriptionFrame downstream.
type STTService struct {
	*pipeline.BaseProcessor
	cfg      STTConfig
	endpoint string
	client   *http.Client
	tokens   *cloudTokenProvider

	mu      sync.Mutex
	audioCh chan []byte
	runDone context.CancelFunc
	closed  bool
}

// NewSTTService creates a Google Cloud Speech-to-Text v2 STTService processor.
func NewSTTService(cfg STTConfig) (*STTService, error) {
	if cfg.Location == "" {
		cfg.Location = "global"
	}
	if cfg.Model == "" {
		cfg.Model = "latest_long"
	}
	if len(cfg.Languages) == 0 {
		cfg.Languages = []string{"en-US"}
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.PhraseBoost <= 0 {
		cfg.PhraseBoost = defaultGooglePhraseBoost
	}
	if cfg.StreamLimit <= 0 {
		cfg.StreamLimit = defaultGoogleStreamLimit
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 200 * time.Millisecond
	}

	tokens, err := newCloudTokenProvider(cfg.CloudCredentials)
	if err != nil {
		return nil, err
	}
	if cfg.ProjectID == "" {
		cfg.ProjectID = tokens.ProjectID()
	}

	endpoint := strings.TrimRight(cfg.Endpoint, "/")
	if endpoint == "" {
		if cfg.Location == "global" {
			endpoint = "https://speech.googleapis.com"
		} else {
			endpoint = fmt.Sprintf("https://%s-speech.googleapis.com", cfg.Location)
		}
	}

	client := cfg.HTTPClient
	if client == nil {
		tr := &http.Transport{ForceAttemptHTTP2: true}
		client = &http.Client{Transport: tr, Timeout: 0}
	}

	s := &STTService{
		cfg:      cfg,
		endpoint: endpoint,
		client:   client,
		tokens:   tokens,
		audioCh:  make(chan []byte, 256),
	}
	s.BaseProcessor = pipeline.NewBaseProcessor("GoogleSTTService", s.handleFrame)
	return s, nil
}

// EndpointURL returns the resolved Google Cloud Speech v2 StreamingRecognize gRPC URL.
func (s *STTService) EndpointURL() string {
	return s.endpoint + googleSpeechV2StreamingPath
}

// RecognizerPath returns the v2 Recognizer resource name used in StreamingRecognizeRequest.
func (s *STTService) RecognizerPath() string {
	return fmt.Sprintf("projects/%s/locations/%s/recognizers/_", s.cfg.ProjectID, s.cfg.Location)
}

// Start starts the background gRPC bidirectional streaming loop.
func (s *STTService) Start(ctx context.Context) error {
	if err := s.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.runDone = cancel
	s.closed = false
	s.mu.Unlock()
	s.Go(func() { s.streamLoop(rctx) })
	return nil
}

// Stop terminates the active gRPC stream and stops the processor.
func (s *STTService) Stop(ctx context.Context) error {
	s.mu.Lock()
	cancel := s.runDone
	s.runDone = nil
	if !s.closed {
		s.closed = true
		close(s.audioCh)
	}
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return s.BaseProcessor.Stop(ctx)
}

func (s *STTService) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return s.PushFrame(ctx, frame, dir)
	}
	if af, ok := frame.(*frames.InputAudioRawFrame); ok && len(af.Audio) > 0 {
		cp := make([]byte, len(af.Audio))
		copy(cp, af.Audio)
		s.mu.Lock()
		closed := s.closed
		ch := s.audioCh
		s.mu.Unlock()
		if !closed {
			select {
			case ch <- cp:
			default:
			}
		}
		return nil
	}
	return s.PushFrame(ctx, frame, dir)
}

func (s *STTService) streamLoop(ctx context.Context) {
	backoff := s.cfg.ReconnectBackoff
	var pending []byte

	for {
		if ctx.Err() != nil {
			return
		}
		// Wait for at least one audio chunk before opening the stream so Google's
		// 5-minute streaming window is not consumed during initial silence.
		if len(pending) == 0 {
			var ok bool
			select {
			case <-ctx.Done():
				return
			case pending, ok = <-s.audioCh:
				if !ok {
					return
				}
			}
		}

		rotated, leftover, err := s.runSingleStream(ctx, pending)
		pending = leftover
		if err == nil {
			backoff = s.cfg.ReconnectBackoff
			if rotated {
				continue
			}
			// Stream closed cleanly (e.g. input channel closed).
			if ctx.Err() != nil {
				return
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		_ = s.PushError(ctx, "google stt stream error", err, false)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(2*time.Second, backoff*2)
	}
}

func (s *STTService) runSingleStream(ctx context.Context, firstChunk []byte) (rotated bool, leftover []byte, err error) {
	tok, err := s.tokens.Token(ctx)
	if err != nil {
		return false, firstChunk, fmt.Errorf("google stt auth: %w", err)
	}

	pr, pw := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.EndpointURL(), pr)
	if err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return false, firstChunk, err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("x-goog-request-params", "recognizer="+url.QueryEscape(s.RecognizerPath()))

	initReq := encodeStreamingConfigRequest(s.RecognizerPath(), s.cfg)
	streamStart := time.Now()

	var writeMu sync.Mutex
	var didRotate bool
	var nextChunk []byte
	writerDone := make(chan struct{})

	go func() {
		defer close(writerDone)
		defer func() { _ = pw.Close() }()

		if err := writeGRPCMessage(pw, initReq); err != nil {
			return
		}
		if len(firstChunk) > 0 {
			if err := writeGRPCMessage(pw, encodeStreamingAudioRequest(firstChunk)); err != nil {
				return
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case chunk, ok := <-s.audioCh:
				if !ok {
					return
				}
				if time.Since(streamStart) >= s.cfg.StreamLimit {
					writeMu.Lock()
					didRotate = true
					nextChunk = chunk
					writeMu.Unlock()
					return
				}
				if err := writeGRPCMessage(pw, encodeStreamingAudioRequest(chunk)); err != nil {
					return
				}
			}
		}
	}()

	resp, err := s.client.Do(req)
	if err != nil {
		_ = pw.CloseWithError(err)
		<-writerDone
		return false, firstChunk, fmt.Errorf("google stt streaming rpc: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = pw.Close()
		<-writerDone
		return false, nil, fmt.Errorf("google stt http status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var readErr error
	for {
		msgBytes, rerr := readGRPCMessage(resp.Body)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			readErr = rerr
			break
		}
		results := decodeStreamingRecognizeResponse(msgBytes)
		for _, res := range results {
			text := strings.TrimSpace(res.transcript)
			if text == "" {
				continue
			}
			lang := res.languageCode
			if lang == "" && len(s.cfg.Languages) > 0 {
				lang = s.cfg.Languages[0]
			}
			if res.isFinal {
				_ = s.PushFrame(ctx, frames.NewTranscriptionFrame(text, "", lang), pipeline.Downstream)
			} else {
				_ = s.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, "", lang), pipeline.Downstream)
			}
		}
	}

	_ = pw.Close()
	<-writerDone

	if readErr != nil {
		return false, nil, readErr
	}
	grpcStatus := resp.Trailer.Get("Grpc-Status")
	if grpcStatus == "" {
		grpcStatus = resp.Header.Get("Grpc-Status")
	}
	if grpcStatus != "" && grpcStatus != "0" {
		grpcMsg := resp.Trailer.Get("Grpc-Message")
		if grpcMsg == "" {
			grpcMsg = resp.Header.Get("Grpc-Message")
		}
		if decoded, uerr := url.PathUnescape(grpcMsg); uerr == nil && decoded != "" {
			grpcMsg = decoded
		}
		return false, nil, fmt.Errorf("google stt grpc status %s: %s", grpcStatus, grpcMsg)
	}

	writeMu.Lock()
	rotated = didRotate
	leftover = nextChunk
	writeMu.Unlock()
	return rotated, leftover, nil
}

func writeGRPCMessage(w io.Writer, msg []byte) error {
	var hdr [5]byte
	hdr[0] = 0 // uncompressed
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(msg)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(msg) > 0 {
		_, err := w.Write(msg)
		return err
	}
	return nil
}

func readGRPCMessage(r io.Reader) ([]byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	if hdr[0] != 0 {
		return nil, fmt.Errorf("unsupported compressed grpc frame flag %d", hdr[0])
	}
	size := binary.BigEndian.Uint32(hdr[1:5])
	buf := make([]byte, size)
	if size > 0 {
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// Protobuf wire encoders matching google/cloud/speech/v2/cloud_speech.proto.

func encodeStreamingAudioRequest(audio []byte) []byte {
	var b []byte
	b = protowire.AppendTag(b, 5, protowire.BytesType) // StreamingRecognizeRequest.audio = 5
	b = protowire.AppendBytes(b, audio)
	return b
}

func encodeStreamingConfigRequest(recognizer string, cfg STTConfig) []byte {
	autoPunct := true
	if cfg.EnableAutomaticPunctuation != nil {
		autoPunct = *cfg.EnableAutomaticPunctuation
	}
	interim := true
	if cfg.EnableInterimResults != nil {
		interim = *cfg.EnableInterimResults
	}

	// ExplicitDecodingConfig: encoding=1 (LINEAR16=1), sample_rate_hertz=2, audio_channel_count=3
	var explicit []byte
	explicit = protowire.AppendTag(explicit, 1, protowire.VarintType)
	explicit = protowire.AppendVarint(explicit, 1) // LINEAR16
	explicit = protowire.AppendTag(explicit, 2, protowire.VarintType)
	explicit = protowire.AppendVarint(explicit, uint64(cfg.SampleRate))
	explicit = protowire.AppendTag(explicit, 3, protowire.VarintType)
	explicit = protowire.AppendVarint(explicit, 1)

	// RecognitionFeatures: enable_automatic_punctuation=4
	var features []byte
	if autoPunct {
		features = protowire.AppendTag(features, 4, protowire.VarintType)
		features = protowire.AppendVarint(features, 1)
	}

	// SpeechAdaptation: repeated AdaptationPhraseSet phrase_sets = 1
	var adaptation []byte
	var inlinePhrases []string
	for _, entry := range cfg.PhraseSets {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.HasPrefix(entry, "projects/") {
			var aps []byte
			aps = protowire.AppendTag(aps, 1, protowire.BytesType) // AdaptationPhraseSet.phrase_set = 1
			aps = protowire.AppendString(aps, entry)
			adaptation = protowire.AppendTag(adaptation, 1, protowire.BytesType)
			adaptation = protowire.AppendBytes(adaptation, aps)
		} else {
			inlinePhrases = append(inlinePhrases, entry)
		}
	}
	if len(inlinePhrases) > 0 {
		var ps []byte
		for _, p := range inlinePhrases {
			var phrase []byte
			phrase = protowire.AppendTag(phrase, 1, protowire.BytesType) // Phrase.value = 1
			phrase = protowire.AppendString(phrase, p)
			phrase = protowire.AppendTag(phrase, 2, protowire.Fixed32Type) // Phrase.boost = 2
			phrase = protowire.AppendFixed32(phrase, math.Float32bits(cfg.PhraseBoost))
			ps = protowire.AppendTag(ps, 3, protowire.BytesType) // PhraseSet.phrases = 3
			ps = protowire.AppendBytes(ps, phrase)
		}
		ps = protowire.AppendTag(ps, 4, protowire.Fixed32Type) // PhraseSet.boost = 4
		ps = protowire.AppendFixed32(ps, math.Float32bits(cfg.PhraseBoost))

		var aps []byte
		aps = protowire.AppendTag(aps, 2, protowire.BytesType) // AdaptationPhraseSet.inline_phrase_set = 2
		aps = protowire.AppendBytes(aps, ps)
		adaptation = protowire.AppendTag(adaptation, 1, protowire.BytesType)
		adaptation = protowire.AppendBytes(adaptation, aps)
	}

	// RecognitionConfig: features=2, adaptation=6, explicit_decoding_config=8, model=9, language_codes=10
	var recCfg []byte
	if len(features) > 0 {
		recCfg = protowire.AppendTag(recCfg, 2, protowire.BytesType)
		recCfg = protowire.AppendBytes(recCfg, features)
	}
	if len(adaptation) > 0 {
		recCfg = protowire.AppendTag(recCfg, 6, protowire.BytesType)
		recCfg = protowire.AppendBytes(recCfg, adaptation)
	}
	recCfg = protowire.AppendTag(recCfg, 8, protowire.BytesType)
	recCfg = protowire.AppendBytes(recCfg, explicit)
	if cfg.Model != "" {
		recCfg = protowire.AppendTag(recCfg, 9, protowire.BytesType)
		recCfg = protowire.AppendString(recCfg, cfg.Model)
	}
	for _, lang := range cfg.Languages {
		if trimmed := strings.TrimSpace(lang); trimmed != "" {
			recCfg = protowire.AppendTag(recCfg, 10, protowire.BytesType)
			recCfg = protowire.AppendString(recCfg, trimmed)
		}
	}

	// StreamingRecognitionFeatures: interim_results=2
	var streamFeatures []byte
	if interim {
		streamFeatures = protowire.AppendTag(streamFeatures, 2, protowire.VarintType)
		streamFeatures = protowire.AppendVarint(streamFeatures, 1)
	}

	// StreamingRecognitionConfig: config=1, streaming_features=2
	var streamCfg []byte
	streamCfg = protowire.AppendTag(streamCfg, 1, protowire.BytesType)
	streamCfg = protowire.AppendBytes(streamCfg, recCfg)
	if len(streamFeatures) > 0 {
		streamCfg = protowire.AppendTag(streamCfg, 2, protowire.BytesType)
		streamCfg = protowire.AppendBytes(streamCfg, streamFeatures)
	}

	// StreamingRecognizeRequest: recognizer=3, streaming_config=6
	var req []byte
	req = protowire.AppendTag(req, 3, protowire.BytesType)
	req = protowire.AppendString(req, recognizer)
	req = protowire.AppendTag(req, 6, protowire.BytesType)
	req = protowire.AppendBytes(req, streamCfg)
	return req
}

type decodedGoogleResult struct {
	transcript   string
	isFinal      bool
	languageCode string
}

func decodeStreamingRecognizeResponse(b []byte) []decodedGoogleResult {
	var out []decodedGoogleResult
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		if num == 6 && typ == protowire.BytesType { // StreamingRecognizeResponse.results = 6
			resBytes, m := protowire.ConsumeBytes(b)
			if m < 0 {
				break
			}
			b = b[m:]
			if r, ok := decodeStreamingResult(resBytes); ok {
				out = append(out, r)
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			break
		}
		b = b[m:]
	}
	return out
}

func decodeStreamingResult(b []byte) (decodedGoogleResult, bool) {
	var res decodedGoogleResult
	gotAlt := false
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType: // alternatives = 1
			altBytes, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return res, gotAlt
			}
			b = b[m:]
			if !gotAlt {
				if t := decodeAlternativeTranscript(altBytes); t != "" {
					res.transcript = t
					gotAlt = true
				}
			}
		case num == 2 && typ == protowire.VarintType: // is_final = 2
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return res, gotAlt
			}
			b = b[m:]
			res.isFinal = v != 0
		case num == 6 && typ == protowire.BytesType: // language_code = 6
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return res, gotAlt
			}
			b = b[m:]
			res.languageCode = s
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return res, gotAlt
			}
			b = b[m:]
		}
	}
	return res, gotAlt
}

func decodeAlternativeTranscript(b []byte) string {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType { // SpeechRecognitionAlternative.transcript = 1
			s, m := protowire.ConsumeString(b)
			if m < 0 {
				return ""
			}
			return s
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			break
		}
		b = b[m:]
	}
	return ""
}
