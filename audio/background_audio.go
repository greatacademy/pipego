package audio

import (
	"encoding/binary"
	"math"
	"sync"
	"time"
)

// ClipConfig configures a PCM16 audio clip played by BackgroundAudioPlayer.
type ClipConfig struct {
	PCM        []byte
	Volume     float64       // linear gain in [0.0, 1.0], default 0.3
	FadeIn     time.Duration // equal-power sin(phase*pi/2) fade-in duration
	FadeOut    time.Duration // equal-power cos(phase*pi/2) fade-out duration
	Loop       bool
	SampleRate int
}

type activeTrack struct {
	pcm        []byte
	volume     float64
	fadeInN    int
	fadeOutN   int
	loop       bool
	posSamples int
	elapsedN   int
	stopping   bool
	stopAtN    int
	done       bool
}

func newActiveTrack(cfg ClipConfig, defaultRate int) *activeTrack {
	if len(cfg.PCM) < 2 {
		return nil
	}
	sr := cfg.SampleRate
	if sr <= 0 {
		sr = defaultRate
	}
	if sr <= 0 {
		sr = 16000
	}
	vol := cfg.Volume
	if vol <= 0 {
		vol = 0.3
	}
	if vol > 1 {
		vol = 1
	}
	cp := make([]byte, len(cfg.PCM)-(len(cfg.PCM)%2))
	copy(cp, cfg.PCM[:len(cp)])
	return &activeTrack{
		pcm:      cp,
		volume:   vol,
		fadeInN:  int(cfg.FadeIn.Seconds() * float64(sr)),
		fadeOutN: int(cfg.FadeOut.Seconds() * float64(sr)),
		loop:     cfg.Loop,
	}
}

func (tr *activeTrack) requestStop() {
	if !tr.stopping {
		tr.stopping = true
		tr.stopAtN = tr.elapsedN
	}
}

// sampleGain computes the equal-power gain for sample index t (matching LiveKit Agents'
// sin(phase*pi/2) fade-in and cos(phase*pi/2) fade-out envelopes).
func (tr *activeTrack) sampleGain(t int) float64 {
	g := tr.volume
	if tr.fadeInN > 0 && t < tr.fadeInN {
		phase := float64(t) / float64(tr.fadeInN)
		g *= math.Sin(phase * (math.Pi / 2))
	}
	if tr.stopping {
		if tr.fadeOutN <= 0 {
			return 0
		}
		elapsed := t - tr.stopAtN
		if elapsed >= tr.fadeOutN {
			return 0
		}
		if elapsed > 0 {
			phase := float64(elapsed) / float64(tr.fadeOutN)
			g *= math.Cos(phase * (math.Pi / 2))
		}
	}
	return g
}

func (tr *activeTrack) readMixedInto(dst []int32) {
	if tr.done || len(tr.pcm) < 2 {
		return
	}
	totalSamples := len(tr.pcm) / 2
	for i := range dst {
		if tr.posSamples >= totalSamples {
			if !tr.loop {
				tr.done = true
				return
			}
			tr.posSamples = 0
		}
		t := tr.elapsedN
		gain := tr.sampleGain(t)
		tr.elapsedN++

		s := int16(binary.LittleEndian.Uint16(tr.pcm[tr.posSamples*2:]))
		tr.posSamples++

		dst[i] += int32(math.Round(float64(s) * gain))
		if tr.stopping && (tr.fadeOutN <= 0 || t-tr.stopAtN >= tr.fadeOutN) {
			tr.done = true
			return
		}
	}
}

// BackgroundAudioPlayer mixes ambient background audio and state-triggered
// thinking sounds (e.g. keyboard typing, hold music) into outbound PCM16 speech
// using equal-power fade envelopes (inspired by LiveKit Agents' background_audio.py).
type BackgroundAudioPlayer struct {
	mu          sync.Mutex
	sampleRate  int
	ambient     *activeTrack
	thinkingCfg *ClipConfig
	thinking    *activeTrack
}

// NewBackgroundAudioPlayer creates a BackgroundAudioPlayer at sampleRate Hz.
func NewBackgroundAudioPlayer(sampleRate int, ambient *ClipConfig, thinking *ClipConfig) *BackgroundAudioPlayer {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	p := &BackgroundAudioPlayer{sampleRate: sampleRate}
	if ambient != nil {
		p.ambient = newActiveTrack(*ambient, sampleRate)
	}
	if thinking != nil {
		cp := *thinking
		p.thinkingCfg = &cp
	}
	return p
}

// SetThinking starts or fades out the configured thinking audio clip (e.g. when
// the agent enters or leaves the thinking state).
func (p *BackgroundAudioPlayer) SetThinking(active bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if active {
		if p.thinkingCfg != nil && (p.thinking == nil || p.thinking.done || p.thinking.stopping) {
			p.thinking = newActiveTrack(*p.thinkingCfg, p.sampleRate)
		}
		return
	}
	if p.thinking != nil {
		p.thinking.requestStop()
	}
}

// StopAmbient smoothly fades out the ambient track.
func (p *BackgroundAudioPlayer) StopAmbient() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ambient != nil {
		p.ambient.requestStop()
	}
}

// Mix overlays active ambient and thinking tracks onto foreground PCM16 audio
// with saturation clamping. If no background track is active, it returns fg
// untouched (zero-copy fast path).
func (p *BackgroundAudioPlayer) Mix(fg []byte) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()

	hasAmbient := p.ambient != nil && !p.ambient.done
	hasThinking := p.thinking != nil && !p.thinking.done
	if (!hasAmbient && !hasThinking) || len(fg) < 2 {
		return fg
	}

	n := len(fg) / 2
	acc := make([]int32, n)
	for i := range n {
		acc[i] = int32(int16(binary.LittleEndian.Uint16(fg[i*2:])))
	}
	if hasAmbient {
		p.ambient.readMixedInto(acc)
	}
	if hasThinking {
		p.thinking.readMixedInto(acc)
	}

	out := make([]byte, n*2)
	for i, v := range acc {
		if v > math.MaxInt16 {
			v = math.MaxInt16
		} else if v < math.MinInt16 {
			v = math.MinInt16
		}
		binary.LittleEndian.PutUint16(out[i*2:], uint16(int16(v)))
	}
	return out
}
