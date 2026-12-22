package audio_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func synthSinePCM16(sampleRate, numSamples int, freqHz, amp float64) []byte {
	pcm := make([]byte, numSamples*2)
	for i := range numSamples {
		v := int16(amp * 32767.0 * math.Sin(2*math.Pi*freqHz*float64(i)/float64(sampleRate)))
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(v))
	}
	return pcm
}

func TestG722WidebandCodecRoundTrip(t *testing.T) {
	codec := audio.NewG722Codec()
	defer func() { _ = codec.Close() }()

	// 40ms @ 16kHz = 640 samples (320 encoded G.722 bytes), 1000 Hz tone
	inPCM := synthSinePCM16(16000, 640, 1000.0, 0.5)
	encoded, err := codec.Encode(inPCM)
	if err != nil {
		t.Fatalf("G722 Encode: %v", err)
	}
	if len(encoded) != 320 {
		t.Fatalf("expected 320 G722 bytes, got %d", len(encoded))
	}
	decoded, err := codec.Decode(encoded)
	if err != nil {
		t.Fatalf("G722 Decode: %v", err)
	}
	if len(decoded) != len(inPCM) {
		t.Fatalf("expected %d PCM bytes, got %d", len(inPCM), len(decoded))
	}
	inRMS := audio.RMSVolume(inPCM[128:])
	outRMS := audio.RMSVolume(decoded[128:])
	if outRMS < inRMS*0.6 || outRMS > inRMS*1.4 {
		t.Fatalf("G722 decoded RMS %f drifted too far from input RMS %f", outRMS, inRMS)
	}
}

func TestOpusCodec48kHzRoundTrip(t *testing.T) {
	if !audio.OpusAvailable() {
		t.Skip("libopus not installed on host")
	}
	codec, err := audio.NewOpusCodec(1)
	if err != nil {
		t.Fatalf("NewOpusCodec: %v", err)
	}
	defer func() { _ = codec.Close() }()

	frame := synthSinePCM16(48000, 960, 440.0, 0.5)
	var lastDecoded []byte
	for range 3 {
		pkt, err := codec.Encode(frame)
		if err != nil {
			t.Fatalf("Opus Encode: %v", err)
		}
		if len(pkt) == 0 {
			t.Fatal("Opus Encode returned empty packet")
		}
		dec, err := codec.Decode(pkt)
		if err != nil {
			t.Fatalf("Opus Decode: %v", err)
		}
		if len(dec) != 1920 {
			t.Fatalf("expected 1920 decoded bytes, got %d", len(dec))
		}
		lastDecoded = dec
	}
	if rms := audio.RMSVolume(lastDecoded); rms < 0.15 {
		t.Fatalf("Opus decoded audio RMS too low: %f", rms)
	}
}

func TestVolumeNormalizationAndFilterChain(t *testing.T) {
	quiet := synthSinePCM16(16000, 320, 440.0, 0.03)
	origDB := audio.VolumeDBFS(quiet)
	norm := audio.NormalizePCM16(quiet, -12.0, 15.0)
	normDB := audio.VolumeDBFS(norm)
	if normDB <= origDB+6.0 {
		t.Fatalf("expected normalized dBFS (%f) to increase over original (%f)", normDB, origDB)
	}

	smoother := audio.NewExponentialVolumeSmoother(0.5)
	v1 := smoother.Update(norm)
	v2 := smoother.Update(make([]byte, 640))
	if v2 >= v1 || v2 <= 0 {
		t.Fatalf("expected smoothed decay 0 < %f < %f", v2, v1)
	}
}

func TestS3StorageSigV4AndDiskStreamRecorder(t *testing.T) {
	var gotAuth, gotHash, gotPath string
	var gotLen int
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAuth = r.Header.Get("Authorization")
			gotHash = r.Header.Get("X-Amz-Content-Sha256")
			gotPath = r.URL.Path
			body, _ := io.ReadAll(r.Body)
			gotLen = len(body)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	s3 := audio.NewS3Storage(audio.S3Config{
		Region:          "us-west-2",
		Bucket:          "call-recordings",
		Prefix:          "2026/12",
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "secretkeyexample",
		UsePathStyle:    true,
		HTTPClient:      client,
		Now:             func() time.Time { return time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC) },
	})

	rec, err := audio.NewDiskStreamRecorder(16000, true)
	if err != nil {
		t.Fatalf("NewDiskStreamRecorder: %v", err)
	}
	if err := rec.AppendUser(synthSinePCM16(16000, 320, 440, 0.4)); err != nil {
		t.Fatalf("AppendUser: %v", err)
	}
	if err := rec.AppendBot(synthSinePCM16(16000, 320, 880, 0.4)); err != nil {
		t.Fatalf("AppendBot: %v", err)
	}
	wav, err := rec.Finalize(context.Background(), s3, "session-42.wav")
	if err != nil {
		t.Fatalf("Finalize with S3 upload: %v", err)
	}
	if len(wav) <= 44 || gotLen != len(wav) {
		t.Fatalf("unexpected wav length %d / uploaded %d", len(wav), gotLen)
	}
	if gotPath != "/call-recordings/2026/12/session-42.wav" {
		t.Fatalf("unexpected S3 path: %s", gotPath)
	}
	if gotAuth == "" || gotHash == "" {
		t.Fatalf("missing SigV4 headers: auth=%q hash=%q", gotAuth, gotHash)
	}
}
