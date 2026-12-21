package audio

import "encoding/binary"

const (
	ulawBias = 0x84
	ulawClip = 32635
)

var (
	ulawDecodeTable [256]int16
	alawDecodeTable [256]int16
)

func init() {
	for i := range 256 {
		ulawDecodeTable[i] = decodeULawByte(byte(i))
		alawDecodeTable[i] = decodeALawByte(byte(i))
	}
}

func decodeULawByte(u byte) int16 {
	u = ^u
	sign := u & 0x80
	exponent := (u >> 4) & 0x07
	mantissa := u & 0x0F
	sample := int16(((int(mantissa) << 3) + ulawBias) << exponent)
	sample -= ulawBias
	if sign != 0 {
		return -sample
	}
	return sample
}

func encodeULawSample(sample int16) byte {
	var sign byte
	s := int(sample)
	if s < 0 {
		sign = 0x80
		s = -s
	}
	if s > ulawClip {
		s = ulawClip
	}
	s += ulawBias

	exponent := byte(7)
	for expMask := 0x4000; exponent > 0 && (s&expMask) == 0; exponent-- {
		expMask >>= 1
	}
	mantissa := byte((s >> (exponent + 3)) & 0x0F)
	return ^(sign | (exponent << 4) | mantissa)
}

func decodeALawByte(a byte) int16 {
	a ^= 0x55
	sign := a & 0x80
	exponent := (a >> 4) & 0x07
	mantissa := int(a & 0x0F)
	var sample int
	if exponent == 0 {
		sample = (mantissa << 4) + 8
	} else {
		sample = ((mantissa << 4) + 0x108) << (exponent - 1)
	}
	if sign != 0 {
		return int16(sample)
	}
	return int16(-sample)
}

func encodeALawSample(sample int16) byte {
	s := int(sample)
	var sign byte
	if s >= 0 {
		sign = 0x80
	} else {
		s = -s - 1
	}
	if s > 32767 {
		s = 32767
	}
	var comp byte
	if s >= 256 {
		exponent := byte(7)
		for expMask := 0x4000; exponent > 1 && (s&expMask) == 0; exponent-- {
			expMask >>= 1
		}
		mantissa := byte((s >> (exponent + 3)) & 0x0F)
		comp = (exponent << 4) | mantissa
	} else {
		comp = byte(s >> 4)
	}
	return (sign | comp) ^ 0x55
}

// EncodeULaw encodes little-endian PCM16 samples into G.711 μ-law bytes.
func EncodeULaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := range n {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2:]))
		out[i] = encodeULawSample(s)
	}
	return out
}

// DecodeULaw decodes G.711 μ-law bytes into little-endian PCM16 samples.
func DecodeULaw(ulaw []byte) []byte {
	out := make([]byte, len(ulaw)*2)
	for i, b := range ulaw {
		binary.LittleEndian.PutUint16(out[i*2:], uint16(ulawDecodeTable[b]))
	}
	return out
}

// EncodeALaw encodes little-endian PCM16 samples into G.711 A-law bytes.
func EncodeALaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := range n {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2:]))
		out[i] = encodeALawSample(s)
	}
	return out
}

// DecodeALaw decodes G.711 A-law bytes into little-endian PCM16 samples.
func DecodeALaw(alaw []byte) []byte {
	out := make([]byte, len(alaw)*2)
	for i, b := range alaw {
		binary.LittleEndian.PutUint16(out[i*2:], uint16(alawDecodeTable[b]))
	}
	return out
}
