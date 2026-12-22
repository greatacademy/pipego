package moq_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/transports/moq"
)

func TestTranscriptWatermarkReplayAndEpochRollover(t *testing.T) {
	var w moq.TranscriptWatermark

	if !moq.AcceptTranscriptRecord(&w, []byte(`{"type":"user-transcription","seq":1,"epoch":"e1"}`)) {
		t.Fatal("expected first record to be accepted")
	}
	if moq.AcceptTranscriptRecord(&w, []byte(`{"type":"user-transcription","seq":1,"epoch":"e1"}`)) {
		t.Fatal("expected replayed seq=1 in epoch e1 to be dropped")
	}
	if moq.AcceptTranscriptRecord(&w, []byte(`{"type":"user-transcription","seq":0,"epoch":"e1"}`)) {
		t.Fatal("expected older seq=0 in epoch e1 to be dropped")
	}
	if !moq.AcceptTranscriptRecord(&w, []byte(`{"type":"user-transcription","seq":2,"epoch":"e1"}`)) {
		t.Fatal("expected newer seq=2 in epoch e1 to be accepted")
	}
	// New publisher epoch resets sequence floor.
	if !moq.AcceptTranscriptRecord(&w, []byte(`{"type":"user-transcription","seq":1,"epoch":"e2"}`)) {
		t.Fatal("expected seq=1 in new epoch e2 to be accepted")
	}
	// Non-sequenced messages pass through unconditionally.
	if !moq.AcceptTranscriptRecord(&w, []byte(`{"type":"bot-ready"}`)) {
		t.Fatal("expected non-sequenced message to be accepted")
	}

	stamped := moq.StampTranscriptRecord([]byte(`{"type":"bot-ready"}`), 7, "ep-9")
	var decoded map[string]any
	if err := json.Unmarshal(stamped, &decoded); err != nil {
		t.Fatalf("unmarshal stamped: %v", err)
	}
	if decoded["seq"] != float64(7) || decoded["epoch"] != "ep-9" {
		t.Fatalf("unexpected stamped record: %v", decoded)
	}
}

func TestNativeMoQLiteHangLoopbackViaPurego(t *testing.T) {
	libName := "libpipego_moq.so"
	if runtime.GOOS == "darwin" {
		libName = "libpipego_moq.dylib"
	}
	libPath := filepath.Join("rust", "target", "release", libName)
	if _, err := os.Stat(libPath); err != nil {
		t.Skipf("native moq cdylib not built at %s (%v); run cargo build --release in libs/transports/moq/rust", libPath, err)
	}

	tr, err := moq.NewNativeTransport(moq.NativeConfig{
		RelayURL:    "loopback://",
		Namespace:   "pipego/test",
		BotID:       "loop",
		ClientID:    "loop",
		SampleRate:  48000,
		Channels:    1,
		LibraryPath: libPath,
	})
	if err != nil {
		t.Fatalf("NewNativeTransport: %v", err)
	}
	defer func() { _ = tr.Close() }()

	// Verify standard Hang catalog.json advertises audio/data (opus) + transcript.json.z (stream).
	var cat struct {
		Audio struct {
			Renditions map[string]struct {
				Codec      string `json:"codec"`
				SampleRate int    `json:"sampleRate"`
			} `json:"renditions"`
		} `json:"audio"`
		JSON struct {
			Tracks map[string]struct {
				Mode string `json:"mode"`
			} `json:"tracks"`
		} `json:"json"`
	}
	if err := json.Unmarshal([]byte(tr.CatalogJSON()), &cat); err != nil {
		t.Fatalf("unmarshal catalog.json: %v (raw=%s)", err, tr.CatalogJSON())
	}
	audioCfg, ok := cat.Audio.Renditions["audio/data"]
	if !ok || audioCfg.Codec != "opus" || audioCfg.SampleRate != 48000 {
		t.Fatalf("unexpected audio/data rendition in catalog.json: %+v (raw=%s)", audioCfg, tr.CatalogJSON())
	}
	txCfg, ok := cat.JSON.Tracks["transcript.json.z"]
	if !ok || txCfg.Mode != "stream" {
		t.Fatalf("unexpected transcript.json.z track in catalog.json: %+v (raw=%s)", txCfg, tr.CatalogJSON())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	hIn, err := pipeline.NewHarness(ctx, tr.Input())
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = hIn.Close() }()

	if err := tr.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	pcm1 := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	if err := tr.PublishAudio(ctx, pcm1, 48000, 1); err != nil {
		t.Fatalf("PublishAudio 1: %v", err)
	}
	if g := tr.NextGroup(); g < 2 {
		t.Fatalf("expected NextGroup >= 2, got %d", g)
	}
	pcm2 := []byte{9, 10, 11, 12}
	if err := tr.PublishAudio(ctx, pcm2, 48000, 1); err != nil {
		t.Fatalf("PublishAudio 2: %v", err)
	}

	// Publish two distinct transcript records and one replayed duplicate (same epoch+seq).
	if err := tr.PublishTranscript(map[string]any{
		"label": "rtvi-ai",
		"type":  "bot-ready",
		"seq":   1,
		"epoch": "e1",
	}); err != nil {
		t.Fatalf("PublishTranscript 1: %v", err)
	}
	if err := tr.PublishTranscript(map[string]any{
		"label": "rtvi-ai",
		"type":  "bot-ready",
		"seq":   1,
		"epoch": "e1",
	}); err != nil {
		t.Fatalf("PublishTranscript duplicate: %v", err)
	}
	if err := tr.PublishTranscript(map[string]any{
		"label": "rtvi-ai",
		"type":  "bot-llm-text",
		"seq":   2,
		"epoch": "e1",
	}); err != nil {
		t.Fatalf("PublishTranscript 2: %v", err)
	}

	var gotAudio [][]byte
	var gotMsgs []map[string]any
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		gotAudio = gotAudio[:0]
		gotMsgs = gotMsgs[:0]
		for _, f := range hIn.Downstream() {
			switch v := f.(type) {
			case *frames.InputAudioRawFrame:
				gotAudio = append(gotAudio, v.Audio)
			case *frames.TransportMessageFrame:
				if m, ok := v.Message.(map[string]any); ok {
					gotMsgs = append(gotMsgs, m)
				}
			}
		}
		if len(gotAudio) >= 2 && len(gotMsgs) >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(gotAudio) != 2 {
		t.Fatalf("expected 2 audio frames, got %d (%v)", len(gotAudio), gotAudio)
	}
	if len(gotAudio[0]) != len(pcm1) || len(gotAudio[1]) != len(pcm2) {
		t.Fatalf("unexpected audio payloads: %v vs %v", gotAudio, [][]byte{pcm1, pcm2})
	}
	if len(gotMsgs) != 2 || gotMsgs[0]["type"] != "bot-ready" || gotMsgs[1]["type"] != "bot-llm-text" {
		t.Fatalf("unexpected transcript messages (duplicate should be deduplicated): %+v", gotMsgs)
	}
}
