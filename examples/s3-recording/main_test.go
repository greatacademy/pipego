package main

import (
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/audio"
)

func TestS3RecordingExample(t *testing.T) {
	srv, getUploads := newMockS3Server()
	defer srv.Close()

	cfg := audio.S3Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "voice-recordings",
		Prefix:          "calls/2026",
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "secret-example-key",
		UsePathStyle:    true,
	}

	wavBytes, err := runS3RecordingDemo(t.Context(), cfg, "call-101.wav")
	if err != nil {
		t.Fatalf("runS3RecordingDemo: %v", err)
	}
	if wavBytes <= 44 {
		t.Fatalf("expected non-empty WAV, got %d bytes", wavBytes)
	}

	uploads := getUploads()
	if len(uploads) != 1 {
		t.Fatalf("expected 1 S3 PUT upload, got %d", len(uploads))
	}
	u := uploads[0]
	if u.Path != "/voice-recordings/calls/2026/call-101.wav" {
		t.Fatalf("unexpected S3 path: %q", u.Path)
	}
	if u.ContentType != "audio/wav" {
		t.Fatalf("Content-Type = %q, want audio/wav", u.ContentType)
	}
	if !strings.HasPrefix(u.AuthHeader, "AWS4-HMAC-SHA256 ") {
		t.Fatalf("missing AWS SigV4 Authorization header: %q", u.AuthHeader)
	}
	if len(u.Body) != wavBytes || string(u.Body[:4]) != "RIFF" {
		t.Fatalf("uploaded payload is not a valid RIFF WAV (len=%d)", len(u.Body))
	}
}
