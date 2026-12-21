package audio

import (
	"encoding/binary"
	"math"
)

// Resampler converts PCM16 audio between sample rates.
type Resampler interface {
	Resample(pcm []byte, inRate, outRate int) ([]byte, error)
}

// Denoiser applies noise suppression to PCM16 audio frames.
type Denoiser interface {
	Denoise(pcm []byte, sampleRate int) ([]byte, error)
}

// PCM16ToFloat32 converts little-endian signed 16-bit PCM bytes into normalized [-1, 1] float32 samples.
func PCM16ToFloat32(pcm []byte) []float32 {
	n := len(pcm) / 2
	out := make([]float32, n)
	for i := range n {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2:]))
		out[i] = float32(s) / 32768.0
	}
	return out
}

// Float32ToPCM16 converts normalized [-1, 1] float32 samples into little-endian signed 16-bit PCM bytes.
func Float32ToPCM16(samples []float32) []byte {
	out := make([]byte, len(samples)*2)
	for i, s := range samples {
		clamped := max(-1.0, min(1.0, float64(s)))
		v := int16(math.Round(clamped * 32767.0))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
	}
	return out
}

// RMSVolume returns the normalized [0, 1] root-mean-square amplitude of PCM16 audio.
func RMSVolume(pcm []byte) float64 {
	n := len(pcm) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := range n {
		s := float64(int16(binary.LittleEndian.Uint16(pcm[i*2:]))) / 32768.0
		sum += s * s
	}
	return math.Sqrt(sum / float64(n))
}

// MixPCM16 mixes two mono PCM16 buffers with saturation clamping.
func MixPCM16(a, b []byte) []byte {
	n := max(len(a), len(b)) / 2
	out := make([]byte, n*2)
	for i := range n {
		var sa, sb int32
		if i*2+1 < len(a) {
			sa = int32(int16(binary.LittleEndian.Uint16(a[i*2:])))
		}
		if i*2+1 < len(b) {
			sb = int32(int16(binary.LittleEndian.Uint16(b[i*2:])))
		}
		mixed := max(-32768, min(32767, sa+sb))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(int16(mixed)))
	}
	return out
}

// LinearResampler performs fast pure-Go linear interpolation resampling on mono PCM16.
type LinearResampler struct{}

// Resample resamples mono PCM16 audio from inRate to outRate.
func (LinearResampler) Resample(pcm []byte, inRate, outRate int) ([]byte, error) {
	if inRate == outRate || len(pcm) < 2 {
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		return cp, nil
	}
	inSamples := len(pcm) / 2
	outSamples := int(math.Round(float64(inSamples) * float64(outRate) / float64(inRate)))
	if outSamples <= 0 {
		return nil, nil
	}
	out := make([]byte, outSamples*2)
	ratio := float64(inRate) / float64(outRate)
	for i := range outSamples {
		pos := float64(i) * ratio
		idx := int(pos)
		frac := pos - float64(idx)
		s0 := float64(int16(binary.LittleEndian.Uint16(pcm[min(idx, inSamples-1)*2:])))
		s1 := float64(int16(binary.LittleEndian.Uint16(pcm[min(idx+1, inSamples-1)*2:])))
		v := int16(math.Round(s0 + (s1-s0)*frac))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
	}
	return out, nil
}
