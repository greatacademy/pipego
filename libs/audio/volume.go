package audio

import (
	"context"
	"encoding/binary"
	"math"
	"sync"
)

const minDBFS = -100.0

// VolumeDBFS computes the root-mean-square loudness of PCM16 audio in dBFS ([-100, 0]).
func VolumeDBFS(pcm []byte) float64 {
	rms := RMSVolume(pcm)
	if rms <= 1e-5 {
		return minDBFS
	}
	db := 20.0 * math.Log10(rms)
	if db < minDBFS {
		return minDBFS
	}
	if db > 0 {
		return 0
	}
	return db
}

// ApplyGainPCM16 scales mono or stereo PCM16 samples by linear gain with saturation clamping.
func ApplyGainPCM16(pcm []byte, gain float64) []byte {
	n := len(pcm) / 2
	out := make([]byte, n*2)
	if n == 0 {
		return out
	}
	for i := range n {
		s := float64(int16(binary.LittleEndian.Uint16(pcm[i*2:]))) * gain
		clamped := int16(max(-32768.0, min(32767.0, math.Round(s))))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(clamped))
	}
	return out
}

// NormalizePCM16 normalizes PCM16 audio toward targetDBFS (e.g. -20 dBFS),
// capping maximum amplification to maxGainLinear (default 10x / +20 dB).
func NormalizePCM16(pcm []byte, targetDBFS, maxGainLinear float64) []byte {
	if len(pcm) < 2 {
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		return cp
	}
	if maxGainLinear <= 0 {
		maxGainLinear = 10.0
	}
	curDB := VolumeDBFS(pcm)
	if curDB <= minDBFS+1.0 {
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		return cp
	}
	gain := math.Pow(10.0, (targetDBFS-curDB)/20.0)
	if gain > maxGainLinear {
		gain = maxGainLinear
	}
	return ApplyGainPCM16(pcm, gain)
}

// ExponentialVolumeSmoother smooths frame-by-frame audio levels using an EMA filter,
// mirroring Pipecat's exponential smoothing in audio/volume.py.
type ExponentialVolumeSmoother struct {
	mu          sync.Mutex
	alpha       float64
	initialized bool
	level       float64
}

// NewExponentialVolumeSmoother creates a volume smoother with smoothing factor alpha in (0, 1].
func NewExponentialVolumeSmoother(alpha float64) *ExponentialVolumeSmoother {
	if alpha <= 0 || alpha > 1 {
		alpha = 0.3
	}
	return &ExponentialVolumeSmoother{alpha: alpha}
}

// Update feeds a PCM16 chunk and returns the smoothed [0, 1] RMS volume.
func (s *ExponentialVolumeSmoother) Update(pcm []byte) float64 {
	raw := RMSVolume(pcm)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.initialized {
		s.level = raw
		s.initialized = true
		return s.level
	}
	s.level = s.alpha*raw + (1.0-s.alpha)*s.level
	return s.level
}

// Reset resets the smoother state.
func (s *ExponentialVolumeSmoother) Reset() {
	s.mu.Lock()
	s.initialized = false
	s.level = 0
	s.mu.Unlock()
}

// AudioFilter transforms inbound or outbound PCM16 audio streams (e.g. RNNoise,
// Krisp Viva, AIC, Koala, gain normalization, or echo cancellation).
type AudioFilter interface {
	Start(ctx context.Context, sampleRate int) error
	Filter(ctx context.Context, pcm []byte, sampleRate int) ([]byte, error)
	Stop(ctx context.Context) error
}

// DenoiserAudioFilter adapts any Denoiser (such as libs/dsp RNNoise) into an AudioFilter.
type DenoiserAudioFilter struct {
	Denoiser Denoiser
}

// Start is a no-op for stateless/session-managed Denoisers.
func (DenoiserAudioFilter) Start(context.Context, int) error { return nil }

// Filter invokes the underlying Denoiser.
func (f DenoiserAudioFilter) Filter(_ context.Context, pcm []byte, sampleRate int) ([]byte, error) {
	if f.Denoiser == nil {
		return pcm, nil
	}
	return f.Denoiser.Denoise(pcm, sampleRate)
}

// Stop is a no-op for DenoiserAudioFilter.
func (DenoiserAudioFilter) Stop(context.Context) error { return nil }

// FilterChain composes multiple AudioFilters sequentially.
type FilterChain struct {
	Filters []AudioFilter
}

// Start initializes every filter in the chain.
func (c FilterChain) Start(ctx context.Context, sampleRate int) error {
	for _, f := range c.Filters {
		if f != nil {
			if err := f.Start(ctx, sampleRate); err != nil {
				return err
			}
		}
	}
	return nil
}

// Filter passes pcm sequentially through every filter in the chain.
func (c FilterChain) Filter(ctx context.Context, pcm []byte, sampleRate int) ([]byte, error) {
	cur := pcm
	var err error
	for _, f := range c.Filters {
		if f == nil {
			continue
		}
		cur, err = f.Filter(ctx, cur, sampleRate)
		if err != nil {
			return nil, err
		}
	}
	return cur, nil
}

// Stop stops every filter in reverse order.
func (c FilterChain) Stop(ctx context.Context) error {
	var firstErr error
	for i := len(c.Filters) - 1; i >= 0; i-- {
		if c.Filters[i] != nil {
			if err := c.Filters[i].Stop(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}
