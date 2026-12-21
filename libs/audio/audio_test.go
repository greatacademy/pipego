package audio_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
)

func TestG711RoundTrip(t *testing.T) {
	tone, err := audio.GenerateDTMF('5', 8000, 20*time.Millisecond)
	if err != nil {
		t.Fatalf("GenerateDTMF: %v", err)
	}

	u := audio.EncodeULaw(tone)
	if len(u) != len(tone)/2 {
		t.Fatalf("ulaw length: got = %d, want = %d", len(u), len(tone)/2)
	}
	decU := audio.DecodeULaw(u)
	if len(decU) != len(tone) {
		t.Fatalf("decoded ulaw length: got = %d, want = %d", len(decU), len(tone))
	}

	a := audio.EncodeALaw(tone)
	decA := audio.DecodeALaw(a)
	if len(decA) != len(tone) {
		t.Fatalf("decoded alaw length: got = %d, want = %d", len(decA), len(tone))
	}

	if math.Abs(audio.RMSVolume(tone)-audio.RMSVolume(decU)) > 0.05 {
		t.Fatalf("ulaw round-trip RMS diverged too far")
	}
	if math.Abs(audio.RMSVolume(tone)-audio.RMSVolume(decA)) > 0.05 {
		t.Fatalf("alaw round-trip RMS diverged too far")
	}
}

func TestWAVEncodeDecode(t *testing.T) {
	pcm, err := audio.GenerateDTMF('#', 16000, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("GenerateDTMF: %v", err)
	}
	wav := audio.EncodeWAV(pcm, 16000, 1)
	gotPCM, fmtInfo, err := audio.DecodeWAV(wav)
	if err != nil {
		t.Fatalf("DecodeWAV: %v", err)
	}
	if fmtInfo.SampleRate != 16000 || fmtInfo.NumChannels != 1 || fmtInfo.BitsPerSamp != 16 {
		t.Fatalf("unexpected WAV format: %+v", fmtInfo)
	}
	if len(gotPCM) != len(pcm) {
		t.Fatalf("PCM len: got = %d, want = %d", len(gotPCM), len(pcm))
	}
}

func TestLinearResampler(t *testing.T) {
	in := make([]byte, 320) // 10ms @ 16kHz
	out, err := (audio.LinearResampler{}).Resample(in, 16000, 8000)
	if err != nil {
		t.Fatalf("Resample: %v", err)
	}
	if len(out) != 160 {
		t.Fatalf("got = %d bytes, want = 160", len(out))
	}
}

type staticVAD float64

func (s staticVAD) VoiceConfidence(_ context.Context, _ []byte, _ int) (float64, error) {
	return float64(s), nil
}

func TestVADControllerHysteresis(t *testing.T) {
	loud, _ := audio.GenerateDTMF('1', 16000, 100*time.Millisecond)
	silent := make([]byte, len(loud))

	params := audio.VADParams{
		Confidence: 0.7,
		StartSecs:  0.2,
		StopSecs:   0.2,
		MinVolume:  0.01,
	}
	ctrl := audio.NewVADController(staticVAD(0.95), params)

	st, _ := ctrl.Analyze(t.Context(), loud, 16000)
	if st != audio.VADStateStarting {
		t.Fatalf("after 100ms loud: got = %v, want = Starting", st)
	}
	st, _ = ctrl.Analyze(t.Context(), loud, 16000)
	if st != audio.VADStateSpeaking {
		t.Fatalf("after 200ms loud: got = %v, want = Speaking", st)
	}
	st, _ = ctrl.Analyze(t.Context(), silent, 16000)
	if st != audio.VADStateStopping {
		t.Fatalf("after 100ms silent: got = %v, want = Stopping", st)
	}
	st, _ = ctrl.Analyze(t.Context(), silent, 16000)
	if st != audio.VADStateQuiet {
		t.Fatalf("after 200ms silent: got = %v, want = Quiet", st)
	}
}
