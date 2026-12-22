package frames

import "sync"

// AudioPool recycles PCM byte slices on the real-time audio hot path to minimize
// garbage collector pressure.
type AudioPool struct {
	size int
	pool sync.Pool
}

// NewAudioPool creates an AudioPool whose buffers have an initial capacity of size bytes.
func NewAudioPool(size int) *AudioPool {
	if size <= 0 {
		size = 640 // 20ms of 16kHz mono 16-bit PCM
	}
	p := &AudioPool{size: size}
	p.pool.New = func() any {
		b := make([]byte, 0, p.size)
		return &b
	}
	return p
}

// Get returns a byte slice of length n backed by a pooled buffer.
func (p *AudioPool) Get(n int) []byte {
	bp := p.pool.Get().(*[]byte)
	b := *bp
	if cap(b) < n {
		b = make([]byte, n)
	} else {
		b = b[:n]
	}
	return b
}

// Put returns a buffer to the pool if its capacity is reasonable.
func (p *AudioPool) Put(b []byte) {
	if b == nil || cap(b) > p.size*16 {
		return
	}
	b = b[:0]
	p.pool.Put(&b)
}

// NewPooledInputAudioFrame copies src into a pooled buffer and returns an
// InputAudioRawFrame whose Release method returns the buffer to p.
func (p *AudioPool) NewPooledInputAudioFrame(src []byte, sampleRate, numChannels int) *InputAudioRawFrame {
	buf := p.Get(len(src))
	copy(buf, src)
	f := NewInputAudioRawFrame(buf, sampleRate, numChannels)
	f.release = p.Put
	return f
}

// NewPooledTTSAudioFrame copies src into a pooled buffer and returns a
// TTSAudioRawFrame whose Release method returns the buffer to p.
func (p *AudioPool) NewPooledTTSAudioFrame(src []byte, sampleRate, numChannels int) *TTSAudioRawFrame {
	buf := p.Get(len(src))
	copy(buf, src)
	f := NewTTSAudioRawFrame(buf, sampleRate, numChannels)
	f.release = p.Put
	return f
}
