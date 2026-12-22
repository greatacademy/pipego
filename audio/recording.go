package audio

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// SpeechSegmentBuffer maintains a pre-roll ring buffer during silence and
// accumulates continuous PCM16 audio during active speech for segmented STT.
type SpeechSegmentBuffer struct {
	mu         sync.Mutex
	maxPreRoll int
	preRoll    []byte
	speech     []byte
	inSpeech   bool
}

// NewSpeechSegmentBuffer creates a buffer keeping preRollDuration of audio before speech onset.
func NewSpeechSegmentBuffer(sampleRate int, preRollDuration time.Duration) *SpeechSegmentBuffer {
	bytesPerSec := sampleRate * 2
	maxPre := int(float64(bytesPerSec) * preRollDuration.Seconds())
	if maxPre%2 == 1 {
		maxPre++
	}
	return &SpeechSegmentBuffer{maxPreRoll: maxPre}
}

// Append feeds a PCM16 chunk into either the pre-roll ring or the active speech buffer.
func (b *SpeechSegmentBuffer) Append(pcm []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inSpeech {
		b.speech = append(b.speech, pcm...)
		return
	}
	if b.maxPreRoll <= 0 {
		return
	}
	b.preRoll = append(b.preRoll, pcm...)
	if len(b.preRoll) > b.maxPreRoll {
		b.preRoll = b.preRoll[len(b.preRoll)-b.maxPreRoll:]
	}
}

// StartSpeech begins a speech segment, prepending the buffered pre-roll audio.
func (b *SpeechSegmentBuffer) StartSpeech() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inSpeech = true
	b.speech = append(b.speech[:0], b.preRoll...)
	b.preRoll = b.preRoll[:0]
}

// EndSpeech completes the active speech segment and returns the accumulated PCM16 audio.
func (b *SpeechSegmentBuffer) EndSpeech() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inSpeech = false
	out := make([]byte, len(b.speech))
	copy(out, b.speech)
	b.speech = b.speech[:0]
	return out
}

// LoopMixer mixes foreground PCM16 audio with a looping background track at a given volume.
type LoopMixer struct {
	mu     sync.Mutex
	bg     []byte
	offset int
	volume float64
}

// NewLoopMixer creates a LoopMixer from mono PCM16 background audio and volume in [0, 1].
func NewLoopMixer(bgPCM []byte, volume float64) *LoopMixer {
	if volume < 0 {
		volume = 0
	}
	if volume > 1 {
		volume = 1
	}
	return &LoopMixer{bg: append([]byte(nil), bgPCM...), volume: volume}
}

// Mix mixes fgPCM with the next len(fgPCM) bytes of the looping background audio.
func (m *LoopMixer) Mix(fgPCM []byte) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.bg) < 2 || len(fgPCM) < 2 {
		cp := make([]byte, len(fgPCM))
		copy(cp, fgPCM)
		return cp
	}
	n := len(fgPCM) / 2
	out := make([]byte, n*2)
	bgSamples := len(m.bg) / 2
	for i := range n {
		fg := float64(int16(binary.LittleEndian.Uint16(fgPCM[i*2:])))
		bgIdx := (m.offset + i) % bgSamples
		bg := float64(int16(binary.LittleEndian.Uint16(m.bg[bgIdx*2:]))) * m.volume
		mixed := int16(max(-32768.0, min(32767.0, math.Round(fg+bg))))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(mixed))
	}
	m.offset = (m.offset + n) % bgSamples
	return out
}

// RecordingStorage persists recorded WAV audio tracks.
type RecordingStorage interface {
	Save(ctx context.Context, name string, wavData []byte) error
}

// LocalFileStorage writes WAV recordings to a directory on disk.
type LocalFileStorage struct {
	Dir string
}

// Save writes wavData to Dir/name.
func (s LocalFileStorage) Save(_ context.Context, name string, wavData []byte) error {
	if err := os.MkdirAll(s.Dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(s.Dir, filepath.Base(name)), wavData, 0o600)
}

// BufferRecorder records full-duplex user and bot PCM16 tracks and exports them
// as either mono mixdown or 2-channel stereo WAV.
type BufferRecorder struct {
	mu         sync.Mutex
	sampleRate int
	stereo     bool
	userBuf    []byte
	botBuf     []byte
}

// NewBufferRecorder creates a full-duplex BufferRecorder.
func NewBufferRecorder(sampleRate int, stereo bool) *BufferRecorder {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	return &BufferRecorder{sampleRate: sampleRate, stereo: stereo}
}

// AppendUser appends mono PCM16 user audio.
func (r *BufferRecorder) AppendUser(pcm []byte) {
	r.mu.Lock()
	r.userBuf = append(r.userBuf, pcm...)
	r.mu.Unlock()
}

// AppendBot appends mono PCM16 bot audio.
func (r *BufferRecorder) AppendBot(pcm []byte) {
	r.mu.Lock()
	r.botBuf = append(r.botBuf, pcm...)
	r.mu.Unlock()
}

// ExportWAV encodes the recorded tracks as a RIFF WAV byte slice (mono or interleaved stereo).
func (r *BufferRecorder) ExportWAV() []byte {
	r.mu.Lock()
	u := append([]byte(nil), r.userBuf...)
	b := append([]byte(nil), r.botBuf...)
	r.mu.Unlock()

	if !r.stereo {
		return EncodeWAV(MixPCM16(u, b), r.sampleRate, 1)
	}
	n := max(len(u), len(b)) / 2
	interleaved := make([]byte, n*4)
	for i := range n {
		if i*2+1 < len(u) {
			interleaved[i*4] = u[i*2]
			interleaved[i*4+1] = u[i*2+1]
		}
		if i*2+1 < len(b) {
			interleaved[i*4+2] = b[i*2]
			interleaved[i*4+3] = b[i*2+1]
		}
	}
	return EncodeWAV(interleaved, r.sampleRate, 2)
}

// DTMFAggregator collects keypad digits until terminator (default '#') or timeout.
type DTMFAggregator struct {
	mu         sync.Mutex
	terminator string
	buf        strings.Builder
}

// NewDTMFAggregator creates a DTMFAggregator terminating on terminator (default "#").
func NewDTMFAggregator(terminator string) *DTMFAggregator {
	if terminator == "" {
		terminator = "#"
	}
	return &DTMFAggregator{terminator: terminator}
}

// PushDigit appends digit and returns (completedSequence, true) if terminator was hit.
func (d *DTMFAggregator) PushDigit(digit string) (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if digit == d.terminator {
		out := d.buf.String()
		d.buf.Reset()
		return out, out != ""
	}
	d.buf.WriteString(digit)
	return "", false
}

// Flush returns any accumulated digits and resets the buffer.
func (d *DTMFAggregator) Flush() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.buf.String()
	d.buf.Reset()
	return out
}
