package google_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	"github.com/greatacademy/pipego/providers/google"
)

func makeTestServiceAccountJSON(t *testing.T, tokenURI, projectID string) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	b, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"project_id":   projectID,
		"client_email": "pipego-test@example.iam.gserviceaccount.com",
		"private_key":  string(pemBytes),
		"token_uri":    tokenURI,
	})
	if err != nil {
		t.Fatalf("marshal sa: %v", err)
	}
	return b
}

func makeWAVWithPCM(pcm []byte) []byte {
	hdr := make([]byte, 44)
	copy(hdr[0:4], "RIFF")
	copy(hdr[8:12], "WAVE")
	return append(hdr, pcm...)
}

func encodeTestGRPCResponse(transcript string, isFinal bool, lang string) []byte {
	var alt []byte
	alt = protowire.AppendTag(alt, 1, protowire.BytesType)
	alt = protowire.AppendString(alt, transcript)

	var res []byte
	res = protowire.AppendTag(res, 1, protowire.BytesType)
	res = protowire.AppendBytes(res, alt)
	if isFinal {
		res = protowire.AppendTag(res, 2, protowire.VarintType)
		res = protowire.AppendVarint(res, 1)
	}
	if lang != "" {
		res = protowire.AppendTag(res, 6, protowire.BytesType)
		res = protowire.AppendString(res, lang)
	}

	var resp []byte
	resp = protowire.AppendTag(resp, 6, protowire.BytesType)
	resp = protowire.AppendBytes(resp, res)

	framed := make([]byte, 5+len(resp))
	framed[0] = 0
	binary.BigEndian.PutUint32(framed[1:5], uint32(len(resp)))
	copy(framed[5:], resp)
	return framed
}

func TestGoogleCloudTTSWithServiceAccountAuth(t *testing.T) {
	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" || r.Form.Get("assertion") == "" {
			http.Error(w, "invalid jwt grant", http.StatusBadRequest)
			return
		}
		tokenCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.test-token",
			"expires_in":   3600,
		})
	}))
	defer tokenSrv.Close()

	var gotReq map[string]any
	var gotAuth string
	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/text:synthesize" {
			http.NotFound(w, r)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		wav := makeWAVWithPCM([]byte{11, 22, 33, 44})
		_ = json.NewEncoder(w).Encode(map[string]string{
			"audioContent": base64.StdEncoding.EncodeToString(wav),
		})
	}))
	defer ttsSrv.Close()

	saJSON := makeTestServiceAccountJSON(t, tokenSrv.URL, "demo-proj")

	// Verify regional endpoint derivation.
	regional, err := google.NewTTSService(google.TTSConfig{
		CloudCredentials: google.CloudCredentials{CredentialsJSON: saJSON},
		Location:         "us-central1",
		Voice:            "cmn-CN-Chirp3-HD-Aoede",
	})
	if err != nil {
		t.Fatalf("NewTTSService regional: %v", err)
	}
	if regional.EndpointURL() != "https://us-central1-texttospeech.googleapis.com/v1/text:synthesize" {
		t.Fatalf("regional EndpointURL = %q", regional.EndpointURL())
	}

	tts, err := google.NewTTSService(google.TTSConfig{
		CloudCredentials: google.CloudCredentials{CredentialsJSON: saJSON},
		Voice:            "cmn-CN-Chirp3-HD-Aoede",
		Language:         "cmn-CN",
		SampleRate:       24000,
		TextTransform:    func(s string) string { return "【" + s + "】" },
		BaseURL:          ttsSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewTTSService: %v", err)
	}

	audioCh := make(chan []byte, 2)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.TTSAudioRawFrame); ok {
			audioCh <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(tts, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("开始播放"), pipeline.Downstream)
	select {
	case pcm := <-audioCh:
		if len(pcm) != 4 || pcm[0] != 11 || pcm[3] != 44 {
			t.Fatalf("unexpected stripped PCM: %v", pcm)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Google Cloud TTS PCM")
	}

	// Second utterance should reuse cached OAuth2 token.
	_ = p.QueueFrame(t.Context(), frames.NewTTSSpeakFrame("继续播放"), pipeline.Downstream)
	select {
	case <-audioCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for second Google Cloud TTS PCM")
	}

	if gotAuth != "Bearer ya29.test-token" {
		t.Fatalf("Authorization = %q, want Bearer ya29.test-token", gotAuth)
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("expected 1 cached OAuth2 token exchange, got %d", tokenCalls.Load())
	}
	inputObj, _ := gotReq["input"].(map[string]any)
	if inputObj["text"] != "【继续播放】" && inputObj["text"] != "【开始播放】" {
		t.Fatalf("unexpected transformed text: %#v", inputObj)
	}
	voiceObj, _ := gotReq["voice"].(map[string]any)
	if voiceObj["name"] != "cmn-CN-Chirp3-HD-Aoede" || voiceObj["languageCode"] != "cmn-CN" {
		t.Fatalf("unexpected voice payload: %#v", voiceObj)
	}
}

func TestGoogleCloudSTTStreamingGRPC(t *testing.T) {
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.stt-token",
			"expires_in":   3600,
		})
	}))
	defer tokenSrv.Close()

	gotConfigBytes := make(chan []byte, 1)
	gotAudioBytes := make(chan []byte, 1)

	grpcSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/google.cloud.speech.v2.Speech/StreamingRecognize" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer ya29.stt-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			http.Error(w, "bad content type", http.StatusUnsupportedMediaType)
			return
		}

		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		// Read first gRPC message: StreamingRecognizeRequest{recognizer, streaming_config}.
		var hdr [5]byte
		if _, err := io.ReadFull(r.Body, hdr[:]); err != nil {
			return
		}
		n1 := binary.BigEndian.Uint32(hdr[1:5])
		msg1 := make([]byte, n1)
		if _, err := io.ReadFull(r.Body, msg1); err != nil {
			return
		}
		gotConfigBytes <- msg1

		// Read second gRPC message: StreamingRecognizeRequest{audio}.
		if _, err := io.ReadFull(r.Body, hdr[:]); err != nil {
			return
		}
		n2 := binary.BigEndian.Uint32(hdr[1:5])
		msg2 := make([]byte, n2)
		if _, err := io.ReadFull(r.Body, msg2); err != nil {
			return
		}
		gotAudioBytes <- msg2

		// Stream back interim and final StreamingRecognizeResponse frames.
		_, _ = w.Write(encodeTestGRPCResponse("播放", false, "zh-CN"))
		if flusher != nil {
			flusher.Flush()
		}
		_, _ = w.Write(encodeTestGRPCResponse("播放盗梦空间", true, "zh-CN"))
		if flusher != nil {
			flusher.Flush()
		}
		w.Header().Set("Grpc-Status", "0")
	}))
	grpcSrv.EnableHTTP2 = true
	grpcSrv.StartTLS()
	defer grpcSrv.Close()

	saJSON := makeTestServiceAccountJSON(t, tokenSrv.URL, "mavio-proj")

	stt, err := google.NewSTTService(google.STTConfig{
		CloudCredentials: google.CloudCredentials{CredentialsJSON: saJSON},
		Location:         "global",
		Model:            "latest_long",
		Languages:        []string{"zh-CN", "en-US"},
		PhraseSets: []string{
			"projects/mavio-proj/locations/global/phraseSets/media",
			"盗梦空间",
			"Christopher Nolan",
		},
		SampleRate: 16000,
		Endpoint:   grpcSrv.URL,
		HTTPClient: grpcSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewSTTService: %v", err)
	}
	if stt.RecognizerPath() != "projects/mavio-proj/locations/global/recognizers/_" {
		t.Fatalf("RecognizerPath = %q", stt.RecognizerPath())
	}

	interims := make(chan string, 1)
	finals := make(chan string, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		switch tf := f.(type) {
		case *frames.InterimTranscriptionFrame:
			interims <- tf.Text
		case *frames.TranscriptionFrame:
			finals <- tf.Text
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(stt, sink)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewInputAudioRawFrame([]byte{1, 2, 3, 4, 5, 6}, 16000, 1), pipeline.Downstream)

	select {
	case rawCfg := <-gotConfigBytes:
		// Verify wire payload carries recognizer, model, languages, resource phraseSet, and inline phrases.
		s := string(rawCfg)
		for _, want := range []string{
			"projects/mavio-proj/locations/global/recognizers/_",
			"latest_long",
			"zh-CN",
			"en-US",
			"projects/mavio-proj/locations/global/phraseSets/media",
			"盗梦空间",
			"Christopher Nolan",
		} {
			if !strings.Contains(s, want) {
				t.Fatalf("StreamingRecognizeRequest config missing %q", want)
			}
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Google STT config message")
	}

	select {
	case rawAudio := <-gotAudioBytes:
		if len(rawAudio) < 6 {
			t.Fatalf("unexpected encoded audio message len %d", len(rawAudio))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Google STT audio message")
	}

	select {
	case txt := <-interims:
		if txt != "播放" {
			t.Fatalf("interim = %q, want 播放", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Google STT interim")
	}

	select {
	case txt := <-finals:
		if txt != "播放盗梦空间" {
			t.Fatalf("final = %q, want 播放盗梦空间", txt)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Google STT final")
	}
}
