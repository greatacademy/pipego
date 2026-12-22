package audio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

// EnvOpusLibraryPath overrides the dynamic library path for libopus.
const EnvOpusLibraryPath = "PIPEGO_OPUS_LIB_PATH"

// AudioCodec encodes and decodes mono PCM16 frames for RTP / WebRTC / LiveKit / SIP transports.
type AudioCodec interface {
	Name() string
	MIMEType() string
	SampleRate() int
	RTPClockRate() int
	Channels() int
	PayloadType() uint8
	Encode(pcm16 []byte) ([]byte, error)
	Decode(payload []byte) ([]byte, error)
	Close() error
}

// PCMUCodec implements 8kHz G.711 μ-law (RFC 3551 Payload Type 0).
type PCMUCodec struct{}

// Name returns "PCMU".
func (PCMUCodec) Name() string { return "PCMU" }

// MIMEType returns "audio/PCMU".
func (PCMUCodec) MIMEType() string { return "audio/PCMU" }

// SampleRate returns 8000.
func (PCMUCodec) SampleRate() int { return 8000 }

// RTPClockRate returns 8000.
func (PCMUCodec) RTPClockRate() int { return 8000 }

// Channels returns 1.
func (PCMUCodec) Channels() int { return 1 }

// PayloadType returns 0.
func (PCMUCodec) PayloadType() uint8 { return 0 }

// Encode encodes 8kHz PCM16 into μ-law bytes.
func (PCMUCodec) Encode(pcm16 []byte) ([]byte, error) { return EncodeULaw(pcm16), nil }

// Decode decodes μ-law bytes into 8kHz PCM16.
func (PCMUCodec) Decode(payload []byte) ([]byte, error) { return DecodeULaw(payload), nil }

// Close is a no-op.
func (PCMUCodec) Close() error { return nil }

// PCMACodec implements 8kHz G.711 A-law (RFC 3551 Payload Type 8).
type PCMACodec struct{}

// Name returns "PCMA".
func (PCMACodec) Name() string { return "PCMA" }

// MIMEType returns "audio/PCMA".
func (PCMACodec) MIMEType() string { return "audio/PCMA" }

// SampleRate returns 8000.
func (PCMACodec) SampleRate() int { return 8000 }

// RTPClockRate returns 8000.
func (PCMACodec) RTPClockRate() int { return 8000 }

// Channels returns 1.
func (PCMACodec) Channels() int { return 1 }

// PayloadType returns 8.
func (PCMACodec) PayloadType() uint8 { return 8 }

// Encode encodes 8kHz PCM16 into A-law bytes.
func (PCMACodec) Encode(pcm16 []byte) ([]byte, error) { return EncodeALaw(pcm16), nil }

// Decode decodes A-law bytes into 8kHz PCM16.
func (PCMACodec) Decode(payload []byte) ([]byte, error) { return DecodeALaw(payload), nil }

// Close is a no-op.
func (PCMACodec) Close() error { return nil }

// G722Codec implements pure-Go ITU-T G.722 (64 kbps SB-ADPCM) wideband 16kHz audio
// (RFC 3551 Payload Type 9, 8000 Hz historical RTP clock rate, 16000 Hz actual PCM sample rate).
// Supported natively by all WebRTC browsers and wideband SIP endpoints with zero CGO.
type G722Codec struct {
	encMu sync.Mutex
	decMu sync.Mutex
	enc   g722State
	dec   g722State
}

// NewG722Codec creates a stateful ITU-T G.722 wideband codec instance.
func NewG722Codec() *G722Codec {
	c := &G722Codec{}
	c.enc.reset()
	c.dec.reset()
	return c
}

// Name returns "G722".
func (*G722Codec) Name() string { return "G722" }

// MIMEType returns "audio/G722".
func (*G722Codec) MIMEType() string { return "audio/G722" }

// SampleRate returns 16000 (wideband PCM rate).
func (*G722Codec) SampleRate() int { return 16000 }

// RTPClockRate returns 8000 per RFC 3551 §4.5.2 historical G.722 RTP timestamp rate.
func (*G722Codec) RTPClockRate() int { return 8000 }

// Channels returns 1.
func (*G722Codec) Channels() int { return 1 }

// PayloadType returns 9.
func (*G722Codec) PayloadType() uint8 { return 9 }

// Close is a no-op for pure-Go G.722.
func (*G722Codec) Close() error { return nil }

// Encode encodes 16kHz mono PCM16 (pairs of samples) into 64 kbps G.722 bytes (1 byte per 2 samples).
func (c *G722Codec) Encode(pcm16 []byte) ([]byte, error) {
	c.encMu.Lock()
	defer c.encMu.Unlock()
	pairs := len(pcm16) / 4
	out := make([]byte, pairs)
	for i := range pairs {
		x0 := int(int16(binary.LittleEndian.Uint16(pcm16[i*4:])))
		x1 := int(int16(binary.LittleEndian.Uint16(pcm16[i*4+2:])))
		out[i] = c.enc.encodePair(x0, x1)
	}
	return out, nil
}

// Decode decodes 64 kbps G.722 bytes into 16kHz mono PCM16 (2 samples / 4 bytes per G.722 byte).
func (c *G722Codec) Decode(payload []byte) ([]byte, error) {
	c.decMu.Lock()
	defer c.decMu.Unlock()
	out := make([]byte, len(payload)*4)
	for i, code := range payload {
		s0, s1 := c.dec.decodeByte(code)
		binary.LittleEndian.PutUint16(out[i*4:], uint16(s0))
		binary.LittleEndian.PutUint16(out[i*4+2:], uint16(s1))
	}
	return out, nil
}

// ITU-T G.722 QMF and SB-ADPCM tables and state.
var (
	g722QMF = [12]int{3, -11, 12, 32, -210, 951, 3876, -805, 362, -156, 53, -11}
	g722WL  = [8]int{-60, -30, 58, 172, 334, 538, 1198, 3042}
	g722RL4 = [16]int{0, 7, 6, 5, 4, 3, 2, 1, 7, 6, 5, 4, 3, 2, 1, 0}
	g722ILB = [32]int{
		2048, 2093, 2139, 2186, 2233, 2282, 2332, 2383,
		2435, 2489, 2543, 2599, 2656, 2714, 2774, 2834,
		2896, 2960, 3025, 3091, 3158, 3228, 3298, 3371,
		3444, 3520, 3597, 3676, 3756, 3838, 3922, 4008,
	}
	g722QM4 = [16]int{
		0, -20456, -12896, -8968, -6288, -4240, -2584, -1200,
		20456, 12896, 8968, 6288, 4240, 2584, 1200, 0,
	}
	g722QM6 = [64]int{
		-136, -136, -136, -136, -24808, -21904, -19008, -16704,
		-14984, -13512, -12280, -11192, -10232, -9360, -8576, -7856,
		-7192, -6576, -6000, -5456, -4944, -4464, -4008, -3576,
		-3168, -2776, -2400, -2032, -1688, -1360, -1040, -728,
		24808, 21904, 19008, 16704, 14984, 13512, 12280, 11192,
		10232, 9360, 8576, 7856, 7192, 6576, 6000, 5456,
		4944, 4464, 4008, 3576, 3168, 2776, 2400, 2032,
		1688, 1360, 1040, 728, 432, 136, -432, -136,
	}
	g722Q6 = [32]int{
		0, 35, 72, 110, 150, 190, 233, 276,
		323, 370, 422, 473, 530, 587, 650, 714,
		786, 858, 940, 1023, 1121, 1219, 1339, 1458,
		1612, 1765, 1980, 2195, 2557, 2919, 0, 0,
	}
	g722ILN = [32]int{
		0, 63, 62, 31, 30, 29, 28, 27,
		26, 25, 24, 23, 22, 21, 20, 19,
		18, 17, 16, 15, 14, 13, 12, 11,
		10, 9, 8, 7, 6, 5, 4, 0,
	}
	g722ILP = [32]int{
		0, 61, 60, 59, 58, 57, 56, 55,
		54, 53, 52, 51, 50, 49, 48, 47,
		46, 45, 44, 43, 42, 41, 40, 39,
		38, 37, 36, 35, 34, 33, 32, 0,
	}
	g722WH  = [3]int{0, -214, 798}
	g722RH2 = [4]int{2, 1, 2, 1}
	g722QM2 = [4]int{-7408, -1616, 7408, 1616}
)

type g722Band struct {
	s   int
	sp  int
	sz  int
	r   [3]int
	a   [3]int
	ap  [3]int
	p   [3]int
	d   [7]int
	b   [7]int
	bp  [7]int
	sg  [7]int
	nb  int
	det int
}

type g722State struct {
	x    [24]int
	band [2]g722Band
}

func (st *g722State) reset() {
	*st = g722State{}
	st.band[0].det = 32
	st.band[1].det = 8
}

func sat16(v int) int {
	if v > 32767 {
		return 32767
	}
	if v < -32768 {
		return -32768
	}
	return v
}

func (b *g722Band) block4(d int) {
	b.d[0] = d
	b.sg[0] = d >> 15
	b.r[0] = sat16(b.s + d)

	p0 := sat16(b.sz + d)
	b.p[0] = p0

	s0 := p0 >> 15
	s1 := b.p[1] >> 15
	s2 := b.p[2] >> 15

	a1 := b.a[1]
	a2 := b.a[2]
	pa1 := sat16((a1 * 255) >> 8)
	if b.p[1] != 0 && p0 != 0 {
		if s0 == s1 {
			pa1 = sat16(pa1 + 192)
		} else {
			pa1 = sat16(pa1 - 192)
		}
	}
	pa2 := sat16((a2 * 127) >> 7)
	if b.p[2] != 0 && p0 != 0 {
		f := (a1 * 2)
		if f > 8191 {
			f = 8191
		} else if f < -8191 {
			f = -8191
		}
		if s0 != s1 {
			f = -f
		}
		if s0 == s2 {
			pa2 = sat16(pa2 + 128 - (f >> 5))
		} else {
			pa2 = sat16(pa2 - 128 - (f >> 5))
		}
	}
	if pa2 > 12288 {
		pa2 = 12288
	} else if pa2 < -12288 {
		pa2 = -12288
	}
	limit := 15360 - pa2
	if pa1 > limit {
		pa1 = limit
	} else if pa1 < -limit {
		pa1 = -limit
	}
	b.ap[1] = pa1
	b.ap[2] = pa2

	for i := 1; i <= 6; i++ {
		wd := (b.b[i] * 255) >> 8
		if d != 0 && b.d[i] != 0 {
			if b.sg[0] == b.sg[i] {
				wd += 128
			} else {
				wd -= 128
			}
		}
		b.bp[i] = sat16(wd)
	}

	for i := 6; i >= 1; i-- {
		b.d[i] = b.d[i-1]
		b.sg[i] = b.sg[i-1]
		b.b[i] = b.bp[i]
	}
	b.p[2] = b.p[1]
	b.p[1] = b.p[0]
	b.r[2] = b.r[1]
	b.r[1] = b.r[0]
	b.a[1] = b.ap[1]
	b.a[2] = b.ap[2]

	sz := 0
	for i := 1; i <= 6; i++ {
		sz += (b.b[i] * b.d[i]) >> 14
	}
	b.sz = sat16(sz)
	sp := ((b.a[1] * b.r[1]) >> 14) + ((b.a[2] * b.r[2]) >> 14)
	b.sp = sat16(sp)
	b.s = sat16(b.sp + b.sz)
}

func (st *g722State) encodePair(x0, x1 int) byte {
	copy(st.x[:22], st.x[2:24])
	st.x[22] = x0 >> 1
	st.x[23] = x1 >> 1

	var sumEven, sumOdd int
	for i := range 12 {
		sumEven += st.x[22-2*i] * g722QMF[i]
		sumOdd += st.x[23-2*i] * g722QMF[11-i]
	}
	xl := sat16((sumEven + sumOdd) >> 13)
	xh := sat16((sumEven - sumOdd) >> 13)

	// Lower sub-band (6 bits)
	el := sat16(xl - st.band[0].s)
	wd := el
	if wd < 0 {
		wd = ^wd
	}
	detL := st.band[0].det
	mil := 0
	for mil < 29 {
		thresh := (g722Q6[mil+1] * detL) >> 12
		if wd < thresh {
			break
		}
		mil++
	}
	var il int
	if el < 0 {
		il = g722ILN[mil]
	} else {
		il = g722ILP[mil]
	}
	ril := il >> 2
	dlt := (detL * g722QM4[ril]) >> 15
	nbL := ((st.band[0].nb * 127) >> 7) + g722WL[g722RL4[ril]]
	if nbL < 0 {
		nbL = 0
	} else if nbL > 18432 {
		nbL = 18432
	}
	st.band[0].nb = nbL
	wd1 := (nbL >> 6) & 31
	wd2 := 8 - (nbL >> 11)
	if wd2 < 0 {
		st.band[0].det = g722ILB[wd1] << (-wd2)
	} else {
		st.band[0].det = g722ILB[wd1] >> wd2
	}
	if st.band[0].det < 2 {
		st.band[0].det = 2
	}
	st.band[0].block4(dlt)

	// Higher sub-band (2 bits)
	eh := sat16(xh - st.band[1].s)
	wdH := eh
	if wdH < 0 {
		wdH = ^wdH
	}
	detH := st.band[1].det
	threshH := (564 * detH) >> 12
	var ih int
	if wdH >= threshH {
		if eh < 0 {
			ih = 0
		} else {
			ih = 2
		}
	} else {
		if eh < 0 {
			ih = 1
		} else {
			ih = 3
		}
	}
	dh := (detH * g722QM2[ih]) >> 15
	nbH := ((st.band[1].nb * 127) >> 7) + g722WH[g722RH2[ih]]
	if nbH < 0 {
		nbH = 0
	} else if nbH > 22528 {
		nbH = 22528
	}
	st.band[1].nb = nbH
	wdH1 := (nbH >> 6) & 31
	wdH2 := 10 - (nbH >> 11)
	if wdH2 < 0 {
		st.band[1].det = g722ILB[wdH1] << (-wdH2)
	} else {
		st.band[1].det = g722ILB[wdH1] >> wdH2
	}
	if st.band[1].det < 2 {
		st.band[1].det = 2
	}
	st.band[1].block4(dh)

	return byte(((ih & 0x03) << 6) | (il & 0x3F))
}

func (st *g722State) decodeByte(code byte) (int16, int16) {
	il := int(code & 0x3F)
	ih := int((code >> 6) & 0x03)

	// Lower sub-band reconstruction
	ril := il >> 2
	detL := st.band[0].det
	dl := (detL * g722QM6[il]) >> 15
	rl := sat16(st.band[0].s + dl)

	dlt := (detL * g722QM4[ril]) >> 15
	nbL := ((st.band[0].nb * 127) >> 7) + g722WL[g722RL4[ril]]
	if nbL < 0 {
		nbL = 0
	} else if nbL > 18432 {
		nbL = 18432
	}
	st.band[0].nb = nbL
	wd1 := (nbL >> 6) & 31
	wd2 := 8 - (nbL >> 11)
	if wd2 < 0 {
		st.band[0].det = g722ILB[wd1] << (-wd2)
	} else {
		st.band[0].det = g722ILB[wd1] >> wd2
	}
	if st.band[0].det < 2 {
		st.band[0].det = 2
	}
	st.band[0].block4(dlt)

	// Higher sub-band reconstruction
	detH := st.band[1].det
	dh := (detH * g722QM2[ih]) >> 15
	rh := sat16(st.band[1].s + dh)

	nbH := ((st.band[1].nb * 127) >> 7) + g722WH[g722RH2[ih]]
	if nbH < 0 {
		nbH = 0
	} else if nbH > 22528 {
		nbH = 22528
	}
	st.band[1].nb = nbH
	wdH1 := (nbH >> 6) & 31
	wdH2 := 10 - (nbH >> 11)
	if wdH2 < 0 {
		st.band[1].det = g722ILB[wdH1] << (-wdH2)
	} else {
		st.band[1].det = g722ILB[wdH1] >> wdH2
	}
	if st.band[1].det < 2 {
		st.band[1].det = 2
	}
	st.band[1].block4(dh)

	// QMF synthesis filterbank
	copy(st.x[:22], st.x[2:24])
	st.x[22] = rl + rh
	st.x[23] = rl - rh

	var sumOut0, sumOut1 int
	for i := range 12 {
		sumOut0 += st.x[23-2*i] * g722QMF[i]
		sumOut1 += st.x[22-2*i] * g722QMF[11-i]
	}
	s0 := int16(sat16(sumOut0 >> 11))
	s1 := int16(sat16(sumOut1 >> 11))
	return s0, s1
}

// Opus zero-CGO dynamic FFI via ebitengine/purego (loads system libopus.{dylib,so} when available).
const (
	opusApplicationVoIP = 2048
	opusMaxPacketBytes  = 4000
	opusMaxFrameSamples = 5760 // 120ms @ 48kHz
)

type opusLib struct {
	encoderCreate  func(fs int32, channels int32, application int32, errOut *int32) uintptr
	encode         func(st uintptr, pcm *int16, frameSize int32, data *byte, maxDataBytes int32) int32
	encoderDestroy func(st uintptr)
	decoderCreate  func(fs int32, channels int32, errOut *int32) uintptr
	decode         func(st uintptr, data *byte, length int32, pcm *int16, frameSize int32, decodeFEC int32) int32
	decoderDestroy func(st uintptr)
}

var (
	opusOnce sync.Once
	opusSyms *opusLib
	opusErr  error
)

func candidateOpusPaths() []string {
	var paths []string
	if p := os.Getenv(EnvOpusLibraryPath); p != "" {
		paths = append(paths, p)
	}
	switch runtime.GOOS {
	case "darwin":
		paths = append(paths,
			"/opt/homebrew/lib/libopus.0.dylib",
			"/opt/homebrew/lib/libopus.dylib",
			"/usr/local/lib/libopus.0.dylib",
			"/usr/local/lib/libopus.dylib",
			"libopus.0.dylib",
			"libopus.dylib",
		)
	default:
		paths = append(paths,
			"libopus.so.0",
			"libopus.so",
			"/usr/lib/x86_64-linux-gnu/libopus.so.0",
			"/usr/lib/aarch64-linux-gnu/libopus.so.0",
			"/usr/lib/libopus.so.0",
			"/usr/local/lib/libopus.so.0",
		)
	}
	return paths
}

func loadOpusLib() (*opusLib, error) {
	opusOnce.Do(func() {
		var handle uintptr
		var lastErr error
		for _, p := range candidateOpusPaths() {
			h, err := purego.Dlopen(p, purego.RTLD_NOW|purego.RTLD_LOCAL)
			if err == nil && h != 0 {
				handle = h
				break
			}
			lastErr = err
		}
		if handle == 0 {
			opusErr = fmt.Errorf("libopus not found (set %s): %w", EnvOpusLibraryPath, lastErr)
			return
		}
		var lib opusLib
		purego.RegisterLibFunc(&lib.encoderCreate, handle, "opus_encoder_create")
		purego.RegisterLibFunc(&lib.encode, handle, "opus_encode")
		purego.RegisterLibFunc(&lib.encoderDestroy, handle, "opus_encoder_destroy")
		purego.RegisterLibFunc(&lib.decoderCreate, handle, "opus_decoder_create")
		purego.RegisterLibFunc(&lib.decode, handle, "opus_decode")
		purego.RegisterLibFunc(&lib.decoderDestroy, handle, "opus_decoder_destroy")
		opusSyms = &lib
	})
	return opusSyms, opusErr
}

// OpusAvailable reports whether system libopus can be dynamically loaded (zero CGO).
func OpusAvailable() bool {
	lib, err := loadOpusLib()
	return err == nil && lib != nil
}

// OpusCodec implements RFC 6716 48kHz Opus encoding and decoding via zero-CGO purego.
type OpusCodec struct {
	lib      *opusLib
	channels int
	encMu    sync.Mutex
	decMu    sync.Mutex
	enc      uintptr
	dec      uintptr
}

// NewOpusCodec creates a 48kHz OpusCodec (1 or 2 channels).
func NewOpusCodec(channels int) (*OpusCodec, error) {
	if channels <= 0 {
		channels = 1
	}
	lib, err := loadOpusLib()
	if err != nil {
		return nil, err
	}
	var code int32
	enc := lib.encoderCreate(48000, int32(channels), opusApplicationVoIP, &code)
	if enc == 0 || code != 0 {
		return nil, fmt.Errorf("opus_encoder_create failed with code %d", code)
	}
	dec := lib.decoderCreate(48000, int32(channels), &code)
	if dec == 0 || code != 0 {
		lib.encoderDestroy(enc)
		return nil, fmt.Errorf("opus_decoder_create failed with code %d", code)
	}
	return &OpusCodec{
		lib:      lib,
		channels: channels,
		enc:      enc,
		dec:      dec,
	}, nil
}

// Name returns "opus".
func (*OpusCodec) Name() string { return "opus" }

// MIMEType returns "audio/opus".
func (*OpusCodec) MIMEType() string { return "audio/opus" }

// SampleRate returns 48000.
func (*OpusCodec) SampleRate() int { return 48000 }

// RTPClockRate returns 48000.
func (*OpusCodec) RTPClockRate() int { return 48000 }

// Channels returns the configured channel count.
func (c *OpusCodec) Channels() int { return c.channels }

// PayloadType returns 111.
func (*OpusCodec) PayloadType() uint8 { return 111 }

// Encode encodes 48kHz PCM16 audio into an Opus packet. Valid Opus frame sizes at
// 48kHz are 120, 240, 480, 960 (20ms), 1920, or 2880 samples per channel; if pcm16
// is not an exact valid frame size, it pads or encodes a 960-sample (20ms) frame.
func (c *OpusCodec) Encode(pcm16 []byte) ([]byte, error) {
	c.encMu.Lock()
	defer c.encMu.Unlock()
	if c.enc == 0 {
		return nil, errors.New("opus encoder closed")
	}
	totalSamples := len(pcm16) / 2
	if totalSamples == 0 {
		return nil, nil
	}
	samples := make([]int16, totalSamples)
	for i := range totalSamples {
		samples[i] = int16(binary.LittleEndian.Uint16(pcm16[i*2:]))
	}

	perCh := totalSamples / c.channels
	frameSize := validOpusFrameSize48k(perCh)
	needed := frameSize * c.channels
	if len(samples) < needed {
		padded := make([]int16, needed)
		copy(padded, samples)
		samples = padded
	} else if len(samples) > needed {
		samples = samples[:needed]
	}

	pkt := make([]byte, opusMaxPacketBytes)
	n := c.lib.encode(c.enc, unsafe.SliceData(samples), int32(frameSize), unsafe.SliceData(pkt), opusMaxPacketBytes)
	runtime.KeepAlive(samples)
	if n < 0 {
		return nil, fmt.Errorf("opus_encode error %d", n)
	}
	return pkt[:n], nil
}

func validOpusFrameSize48k(perCh int) int {
	switch {
	case perCh <= 120:
		return 120
	case perCh <= 240:
		return 240
	case perCh <= 480:
		return 480
	case perCh <= 960:
		return 960
	case perCh <= 1920:
		return 1920
	default:
		return 2880
	}
}

// Decode decodes a single RFC 6716 Opus packet into 48kHz PCM16 audio.
func (c *OpusCodec) Decode(payload []byte) ([]byte, error) {
	c.decMu.Lock()
	defer c.decMu.Unlock()
	if c.dec == 0 {
		return nil, errors.New("opus decoder closed")
	}
	if len(payload) == 0 {
		return nil, nil
	}
	pcm := make([]int16, opusMaxFrameSamples*c.channels)
	n := c.lib.decode(c.dec, unsafe.SliceData(payload), int32(len(payload)), unsafe.SliceData(pcm), opusMaxFrameSamples, 0)
	runtime.KeepAlive(payload)
	if n < 0 {
		return nil, fmt.Errorf("opus_decode error %d", n)
	}
	total := int(n) * c.channels
	out := make([]byte, total*2)
	for i := range total {
		binary.LittleEndian.PutUint16(out[i*2:], uint16(pcm[i]))
	}
	return out, nil
}

// Close destroys the native Opus encoder and decoder states.
func (c *OpusCodec) Close() error {
	c.encMu.Lock()
	if c.enc != 0 {
		c.lib.encoderDestroy(c.enc)
		c.enc = 0
	}
	c.encMu.Unlock()

	c.decMu.Lock()
	if c.dec != 0 {
		c.lib.decoderDestroy(c.dec)
		c.dec = 0
	}
	c.decMu.Unlock()
	return nil
}

// PreferredWidebandCodec returns a 48kHz OpusCodec when libopus is available on
// the host, falling back seamlessly to pure-Go 16kHz wideband ITU-T G.722.
func PreferredWidebandCodec() AudioCodec {
	if op, err := NewOpusCodec(1); err == nil {
		return op
	}
	return NewG722Codec()
}
