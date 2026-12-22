package pipeline

import (
	"context"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// OutputTransportConfig configures a BaseOutputTransport's real-time audio pacing,
// background mixing, message/DTMF forwarding, and bot-speaking state detection.
type OutputTransportConfig struct {
	SampleRate    int
	NumChannels   int
	ChunkDuration time.Duration
	StopThreshold time.Duration
	Resample      func(pcm []byte, inRate, outRate int) ([]byte, error)
	Mixer         func(pcm []byte) []byte
	WriteAudio    func(ctx context.Context, pcm []byte, sampleRate, numChannels int) error
	WriteVideo    func(ctx context.Context, img *frames.OutputImageRawFrame) error
	WriteMessage  func(ctx context.Context, msg any, urgent bool) error
	WriteDTMF     func(ctx context.Context, digit string) error
	OnEnd         func(ctx context.Context) error
}

// BaseOutputTransport buffers outbound PCM16 audio frames, paces them at real-time
// cadence (default 20ms), emits BotStartedSpeakingFrame and BotStoppedSpeakingFrame
// based on actual playback timing, tracks played audio duration for word-aligned
// interruption truncation, and atomically flushes unplayed audio on InterruptionFrame.
type BaseOutputTransport struct {
	*BaseProcessor
	cfg OutputTransportConfig

	mu          sync.Mutex
	audioBuf    []byte
	speaking    bool
	paused      bool
	notifyCh    chan struct{}
	paceCancel  context.CancelFunc
	playedBytes atomic.Int64
}

// NewBaseOutputTransport constructs a BaseOutputTransport with sensible defaults.
func NewBaseOutputTransport(name string, cfg OutputTransportConfig) *BaseOutputTransport {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.NumChannels <= 0 {
		cfg.NumChannels = 1
	}
	if cfg.ChunkDuration <= 0 {
		cfg.ChunkDuration = 20 * time.Millisecond
	}
	if cfg.StopThreshold <= 0 {
		cfg.StopThreshold = 200 * time.Millisecond
	}
	if cfg.Resample == nil {
		cfg.Resample = linearResamplePCM16
	}
	ot := &BaseOutputTransport{
		cfg:      cfg,
		notifyCh: make(chan struct{}, 1),
	}
	ot.BaseProcessor = NewBaseProcessor(name, ot.handleFrame)
	return ot
}

// Start starts the processor loop and the real-time audio pacing loop.
func (ot *BaseOutputTransport) Start(ctx context.Context) error {
	if err := ot.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	pctx, cancel := context.WithCancel(ctx)
	ot.mu.Lock()
	ot.paceCancel = cancel
	ot.mu.Unlock()
	ot.Go(func() { ot.paceLoop(pctx) })
	return nil
}

// Stop halts the pacing loop and stops the processor.
func (ot *BaseOutputTransport) Stop(ctx context.Context) error {
	ot.mu.Lock()
	cancel := ot.paceCancel
	ot.paceCancel = nil
	ot.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return ot.BaseProcessor.Stop(ctx)
}

// IsBotSpeaking reports whether the transport is currently playing audio.
func (ot *BaseOutputTransport) IsBotSpeaking() bool {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	return ot.speaking
}

// BufferedBytes returns the number of unplayed PCM16 bytes currently queued for pacing.
func (ot *BaseOutputTransport) BufferedBytes() int {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	return len(ot.audioBuf)
}

// RemainingAudioDuration returns the estimated playback duration of queued but
// not-yet-transmitted audio, used by audio-budget TTS pacers (e.g. SentenceStreamPacer).
func (ot *BaseOutputTransport) RemainingAudioDuration() time.Duration {
	bytesPerSec := int64(ot.cfg.SampleRate * ot.cfg.NumChannels * 2)
	if bytesPerSec <= 0 {
		return 0
	}
	return time.Duration(ot.BufferedBytes()) * time.Second / time.Duration(bytesPerSec)
}

// PausePlayback suspends audio transmission while keeping buffered audio intact so
// playback can resume seamlessly if a tentative interruption turns out to be false.
func (ot *BaseOutputTransport) PausePlayback() {
	ot.mu.Lock()
	ot.paused = true
	ot.mu.Unlock()
}

// ResumePlayback resumes audio transmission after PausePlayback.
func (ot *BaseOutputTransport) ResumePlayback() {
	ot.mu.Lock()
	ot.paused = false
	ot.mu.Unlock()
	select {
	case ot.notifyCh <- struct{}{}:
	default:
	}
}

// IsPaused reports whether playback is currently paused for tentative interruption detection.
func (ot *BaseOutputTransport) IsPaused() bool {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	return ot.paused
}

// FlushPlayback atomically clears queued unplayed audio and emits BotStoppedSpeakingFrame
// if the bot was speaking.
func (ot *BaseOutputTransport) FlushPlayback(ctx context.Context) {
	ot.flushPlayback(ctx)
}

// PlayedDuration returns the cumulative duration of audio actually transmitted
// during the current (or most recent) bot speaking utterance.
func (ot *BaseOutputTransport) PlayedDuration() time.Duration {
	bytesPerSec := int64(ot.cfg.SampleRate * ot.cfg.NumChannels * 2)
	if bytesPerSec <= 0 {
		return 0
	}
	b := ot.playedBytes.Load()
	return time.Duration(b) * time.Second / time.Duration(bytesPerSec)
}

// ResetPlayedDuration resets the played-audio counter to zero.
func (ot *BaseOutputTransport) ResetPlayedDuration() {
	ot.playedBytes.Store(0)
}

func (ot *BaseOutputTransport) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return ot.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		ot.flushPlayback(ctx)
		return ot.PushFrame(ctx, frame, dir)
	case *frames.OutputAudioRawFrame:
		ot.enqueueAudio(f.Audio, f.SampleRate)
		return ot.PushFrame(ctx, frame, dir)
	case *frames.TTSAudioRawFrame:
		ot.enqueueAudio(f.Audio, f.SampleRate)
		return ot.PushFrame(ctx, frame, dir)
	case *frames.OutputImageRawFrame:
		if ot.cfg.WriteVideo != nil {
			if err := ot.cfg.WriteVideo(ctx, f); err != nil {
				_ = ot.PushError(ctx, "output transport video write failed", err, false)
			}
		}
		return ot.PushFrame(ctx, frame, dir)
	case *frames.SpriteFrame:
		if ot.cfg.WriteVideo != nil {
			for _, img := range f.Images {
				if err := ot.cfg.WriteVideo(ctx, img); err != nil {
					_ = ot.PushError(ctx, "output transport sprite write failed", err, false)
					break
				}
			}
		}
		return ot.PushFrame(ctx, frame, dir)
	case *frames.TransportMessageFrame:
		if ot.cfg.WriteMessage != nil {
			if err := ot.cfg.WriteMessage(ctx, f.Message, false); err != nil {
				_ = ot.PushError(ctx, "output transport message write failed", err, false)
			}
		}
		return ot.PushFrame(ctx, frame, dir)
	case *frames.TransportMessageUrgentFrame:
		if ot.cfg.WriteMessage != nil {
			if err := ot.cfg.WriteMessage(ctx, f.Message, true); err != nil {
				_ = ot.PushError(ctx, "output transport urgent message write failed", err, false)
			}
		}
		return ot.PushFrame(ctx, frame, dir)
	case *frames.DTMFOutputFrame:
		if ot.cfg.WriteDTMF != nil {
			if err := ot.cfg.WriteDTMF(ctx, f.Digit); err != nil {
				_ = ot.PushError(ctx, "output transport dtmf write failed", err, false)
			}
		}
		return ot.PushFrame(ctx, frame, dir)
	case *frames.EndFrame:
		if ot.cfg.OnEnd != nil {
			_ = ot.cfg.OnEnd(ctx)
		}
		return ot.PushFrame(ctx, frame, dir)
	default:
		return ot.PushFrame(ctx, frame, dir)
	}
}

func (ot *BaseOutputTransport) enqueueAudio(pcm []byte, sampleRate int) {
	if len(pcm) == 0 {
		return
	}
	if sampleRate > 0 && sampleRate != ot.cfg.SampleRate && ot.cfg.Resample != nil {
		if resampled, err := ot.cfg.Resample(pcm, sampleRate, ot.cfg.SampleRate); err == nil && len(resampled) > 0 {
			pcm = resampled
		}
	}
	ot.mu.Lock()
	ot.audioBuf = append(ot.audioBuf, pcm...)
	ot.mu.Unlock()
	select {
	case ot.notifyCh <- struct{}{}:
	default:
	}
}

func (ot *BaseOutputTransport) flushPlayback(ctx context.Context) {
	ot.mu.Lock()
	ot.audioBuf = ot.audioBuf[:0]
	ot.paused = false
	wasSpeaking := ot.speaking
	ot.speaking = false
	ot.mu.Unlock()
	if wasSpeaking {
		_ = ot.PushFrame(ctx, frames.NewBotStoppedSpeakingFrame(), Upstream)
		_ = ot.PushFrame(ctx, frames.NewBotStoppedSpeakingFrame(), Downstream)
	}
}

func (ot *BaseOutputTransport) chunkBytes() int {
	bytesPerSec := ot.cfg.SampleRate * ot.cfg.NumChannels * 2
	n := int(float64(bytesPerSec) * ot.cfg.ChunkDuration.Seconds())
	if n < 2 {
		n = 2
	}
	if n%2 == 1 {
		n++
	}
	return n
}

func (ot *BaseOutputTransport) paceLoop(ctx context.Context) {
	chunkSize := ot.chunkBytes()
	ticker := time.NewTicker(ot.cfg.ChunkDuration)
	defer ticker.Stop()

	var silentFor time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ot.mu.Lock()
			if ot.paused {
				ot.mu.Unlock()
				continue
			}
			if len(ot.audioBuf) == 0 {
				wasSpeaking := ot.speaking
				ot.mu.Unlock()
				if wasSpeaking {
					silentFor += ot.cfg.ChunkDuration
					if silentFor >= ot.cfg.StopThreshold {
						ot.mu.Lock()
						if len(ot.audioBuf) == 0 && ot.speaking {
							ot.speaking = false
							ot.mu.Unlock()
							_ = ot.PushFrame(ctx, frames.NewBotStoppedSpeakingFrame(), Upstream)
							_ = ot.PushFrame(ctx, frames.NewBotStoppedSpeakingFrame(), Downstream)
							silentFor = 0
						} else {
							ot.mu.Unlock()
						}
					}
				}
				continue
			}

			take := min(chunkSize, len(ot.audioBuf))
			chunk := make([]byte, take)
			copy(chunk, ot.audioBuf[:take])
			ot.audioBuf = ot.audioBuf[take:]
			startedNow := !ot.speaking
			ot.speaking = true
			ot.mu.Unlock()
			silentFor = 0

			if startedNow {
				ot.playedBytes.Store(0)
				_ = ot.PushFrame(ctx, frames.NewBotStartedSpeakingFrame(), Upstream)
				_ = ot.PushFrame(ctx, frames.NewBotStartedSpeakingFrame(), Downstream)
			}
			ot.playedBytes.Add(int64(len(chunk)))

			if ot.cfg.Mixer != nil {
				chunk = ot.cfg.Mixer(chunk)
			}
			if ot.cfg.WriteAudio != nil {
				if err := ot.cfg.WriteAudio(ctx, chunk, ot.cfg.SampleRate, ot.cfg.NumChannels); err != nil && ctx.Err() == nil {
					_ = ot.PushError(ctx, "output transport write failed", err, false)
				}
			}
		}
	}
}

func linearResamplePCM16(pcm []byte, inRate, outRate int) ([]byte, error) {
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
