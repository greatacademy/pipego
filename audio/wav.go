package audio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// WAVFormat describes the PCM parameters of a WAV audio payload.
type WAVFormat struct {
	SampleRate  int
	NumChannels int
	BitsPerSamp int
}

// EncodeWAV wraps raw little-endian PCM16 bytes in a standard RIFF WAVE header.
func EncodeWAV(pcm []byte, sampleRate, numChannels int) []byte {
	const bitsPerSample = 16
	byteRate := sampleRate * numChannels * (bitsPerSample / 8)
	blockAlign := numChannels * (bitsPerSample / 8)
	dataSize := len(pcm)
	chunkSize := 36 + dataSize

	var buf bytes.Buffer
	buf.Grow(44 + dataSize)
	buf.WriteString("RIFF")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(chunkSize))
	buf.WriteString("WAVE")
	buf.WriteString("fmt ")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(16)) // PCM subchunk size
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1))  // PCM format
	_ = binary.Write(&buf, binary.LittleEndian, uint16(numChannels))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(sampleRate))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(byteRate))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(blockAlign))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(bitsPerSample))
	buf.WriteString("data")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(dataSize))
	buf.Write(pcm)
	return buf.Bytes()
}

// DecodeWAV parses a RIFF WAVE byte slice and returns its raw PCM bytes and format.
func DecodeWAV(data []byte) ([]byte, WAVFormat, error) {
	if len(data) < 44 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return nil, WAVFormat{}, errors.New("invalid WAV header")
	}

	var format WAVFormat
	offset := 12
	for offset+8 <= len(data) {
		chunkID := string(data[offset : offset+4])
		chunkSize := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		bodyStart := offset + 8
		bodyEnd := bodyStart + chunkSize
		if bodyEnd > len(data) {
			return nil, WAVFormat{}, errors.New("truncated WAV chunk")
		}
		switch chunkID {
		case "fmt ":
			if chunkSize < 16 {
				return nil, WAVFormat{}, errors.New("invalid fmt chunk")
			}
			format.NumChannels = int(binary.LittleEndian.Uint16(data[bodyStart+2 : bodyStart+4]))
			format.SampleRate = int(binary.LittleEndian.Uint32(data[bodyStart+4 : bodyStart+8]))
			format.BitsPerSamp = int(binary.LittleEndian.Uint16(data[bodyStart+14 : bodyStart+16]))
		case "data":
			pcm := make([]byte, chunkSize)
			copy(pcm, data[bodyStart:bodyEnd])
			return pcm, format, nil
		}
		offset = bodyEnd
		if chunkSize%2 == 1 {
			offset++
		}
	}
	return nil, WAVFormat{}, errors.New("WAV data chunk not found")
}

var dtmfFreqs = map[rune][2]float64{
	'1': {697, 1209}, '2': {697, 1336}, '3': {697, 1477}, 'A': {697, 1633},
	'4': {770, 1209}, '5': {770, 1336}, '6': {770, 1477}, 'B': {770, 1633},
	'7': {852, 1209}, '8': {852, 1336}, '9': {852, 1477}, 'C': {852, 1633},
	'*': {941, 1209}, '0': {941, 1336}, '#': {941, 1477}, 'D': {941, 1633},
}

// GenerateDTMF synthesizes a mono PCM16 DTMF tone for digit ('0'-'9', '*', '#', 'A'-'D').
func GenerateDTMF(digit rune, sampleRate int, duration time.Duration) ([]byte, error) {
	freqs, ok := dtmfFreqs[digit]
	if !ok {
		return nil, fmt.Errorf("unsupported DTMF digit %q", digit)
	}
	numSamples := int(float64(sampleRate) * duration.Seconds())
	out := make([]byte, numSamples*2)
	const amp = 0.4
	for i := range numSamples {
		t := float64(i) / float64(sampleRate)
		val := amp * (math.Sin(2*math.Pi*freqs[0]*t) + math.Sin(2*math.Pi*freqs[1]*t))
		s := int16(math.Round(val * 32767.0))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(s))
	}
	return out, nil
}
