// Example s3-recording demonstrates disk-backed full-duplex stereo call
// recording with zero-SDK AWS Signature Version 4 upload to S3 / S3-compatible
// storage (R2, MinIO, GCS S3), mirroring pipecat-examples/audio-recording-s3-multipart-upload.
package main

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type uploadedObject struct {
	Path        string
	ContentType string
	AuthHeader  string
	Body        []byte
}

// newMockS3Server mimics a path-style S3 endpoint so the example and test run offline.
func newMockS3Server() (*httptest.Server, func() []uploadedObject) {
	var mu sync.Mutex
	var uploads []uploadedObject
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		uploads = append(uploads, uploadedObject{
			Path:        r.URL.Path,
			ContentType: r.Header.Get("Content-Type"),
			AuthHeader:  r.Header.Get("Authorization"),
			Body:        body,
		})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	return srv, func() []uploadedObject {
		mu.Lock()
		defer mu.Unlock()
		return append([]uploadedObject(nil), uploads...)
	}
}

func makeSamplePCM(samples int, val int16) []byte {
	b := make([]byte, samples*2)
	for i := range samples {
		binary.LittleEndian.PutUint16(b[i*2:], uint16(val))
	}
	return b
}

func runS3RecordingDemo(ctx context.Context, cfg audio.S3Config, objectName string) (int, error) {
	rec, err := audio.NewDiskStreamRecorder(16000, true) // stereo disk-backed stream
	if err != nil {
		return 0, err
	}

	tap := pipeline.FuncProcessor("RecorderTap", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if dir == pipeline.Downstream {
			switch v := f.(type) {
			case *frames.InputAudioRawFrame:
				if err := rec.AppendUser(v.Audio); err != nil {
					return err
				}
			case *frames.TTSAudioRawFrame:
				if err := rec.AppendBot(v.Audio); err != nil {
					return err
				}
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	if _, err := pipeline.RunTest(ctx, []pipeline.Processor{tap},
		frames.NewInputAudioRawFrame(makeSamplePCM(320, 1200), 16000, 1),
		frames.NewTTSAudioRawFrame(makeSamplePCM(320, -1200), 16000, 1),
	); err != nil {
		return 0, err
	}

	storage := audio.NewS3Storage(cfg)
	wav, err := rec.Finalize(ctx, storage, objectName)
	return len(wav), err
}

func main() {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		srv, _ := newMockS3Server()
		defer srv.Close()
		endpoint = srv.URL
	}
	cfg := audio.S3Config{
		Endpoint:        endpoint,
		Region:          "us-east-1",
		Bucket:          "voice-recordings",
		Prefix:          "calls/2026",
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "secret-example-key",
		UsePathStyle:    true,
	}
	nBytes, err := runS3RecordingDemo(context.Background(), cfg, "call-101.wav")
	if err != nil {
		slog.Error("s3-recording failed", "error", err)
		os.Exit(1)
	}
	slog.Info("uploaded stereo call recording to S3", "wav_bytes", nBytes)
}
