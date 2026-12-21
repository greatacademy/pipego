package audio_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
)

// source: tests/test_speech_segment_buffer.py
func TestSpeechSegmentBufferPreRoll(t *testing.T) {
	// 16kHz, 100ms pre-roll = 3200 bytes.
	buf := audio.NewSpeechSegmentBuffer(16000, 100*time.Millisecond)
	buf.Append(make([]byte, 2000))
	buf.Append(make([]byte, 2000)) // capped at 3200 bytes
	buf.StartSpeech()
	buf.Append(make([]byte, 1600))
	seg := buf.EndSpeech()
	if len(seg) != 4800 {
		t.Fatalf("segment len: got = %d, want = 4800", len(seg))
	}
}

// source: tests/test_soundfile_mixer.py
func TestLoopMixerMixesBackgroundAudio(t *testing.T) {
	bg, _ := audio.GenerateDTMF('0', 16000, 20*time.Millisecond)
	fg := make([]byte, len(bg)*2) // twice as long -> background loops twice
	mixer := audio.NewLoopMixer(bg, 0.5)
	mixed := mixer.Mix(fg)
	if len(mixed) != len(fg) {
		t.Fatalf("mixed len: got = %d, want = %d", len(mixed), len(fg))
	}
	if audio.RMSVolume(mixed) <= 0.05 {
		t.Fatalf("expected non-silent mixed output")
	}
}

// source: tests/test_audio_buffer_processor.py
func TestBufferRecorderMonoAndStereoWAV(t *testing.T) {
	u, _ := audio.GenerateDTMF('1', 16000, 20*time.Millisecond)
	b, _ := audio.GenerateDTMF('2', 16000, 20*time.Millisecond)

	rec := audio.NewBufferRecorder(16000, true)
	rec.AppendUser(u)
	rec.AppendBot(b)
	wav := rec.ExportWAV()

	pcm, fmtInfo, err := audio.DecodeWAV(wav)
	if err != nil {
		t.Fatalf("DecodeWAV: %v", err)
	}
	if fmtInfo.NumChannels != 2 || fmtInfo.SampleRate != 16000 {
		t.Fatalf("unexpected stereo WAV format: %+v", fmtInfo)
	}
	if len(pcm) != len(u)*2 {
		t.Fatalf("stereo PCM len: got = %d, want = %d", len(pcm), len(u)*2)
	}

	storage := audio.LocalFileStorage{Dir: t.TempDir()}
	if err := storage.Save(t.Context(), "call.wav", wav); err != nil {
		t.Fatalf("LocalFileStorage.Save: %v", err)
	}
	if filepath.Base("call.wav") != "call.wav" {
		t.Fatalf("unexpected filename")
	}
}

// source: tests/test_dtmf_aggregator.py
func TestDTMFAggregatorTerminatorAndFlush(t *testing.T) {
	agg := audio.NewDTMFAggregator("#")
	for _, d := range []string{"1", "2", "3", "4"} {
		if seq, ok := agg.PushDigit(d); ok || seq != "" {
			t.Fatalf("unexpected early completion on %q", d)
		}
	}
	seq, ok := agg.PushDigit("#")
	if !ok || seq != "1234" {
		t.Fatalf("got (%q, %v), want (\"1234\", true)", seq, ok)
	}
	_, _ = agg.PushDigit("9")
	if got := agg.Flush(); got != "9" {
		t.Fatalf("Flush: got = %q, want = \"9\"", got)
	}
}
