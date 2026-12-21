package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// OutputTransportConfig configures a BaseOutputTransport's real-time audio pacing
// and bot-speaking state detection.
type OutputTransportConfig struct {
	SampleRate    int
	NumChannels   int
	ChunkDuration time.Duration
	StopThreshold time.Duration
	WriteAudio    func(ctx context.Context, pcm []byte, sampleRate, numChannels int) error
	WriteVideo    func(ctx context.Context, img *frames.OutputImageRawFrame) error
}

// BaseOutputTransport buffers outbound PCM16 audio frames, paces them at real-time
// cadence (default 20ms), emits BotStartedSpeakingFrame and BotStoppedSpeakingFrame
// based on actual playback timing, and atomically flushes unplayed audio on InterruptionFrame.
type BaseOutputTransport struct {
	*BaseProcessor
	cfg OutputTransportConfig

	mu         sync.Mutex
	audioBuf   []byte
	speaking   bool
	notifyCh   chan struct{}
	paceCancel context.CancelFunc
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

func (ot *BaseOutputTransport) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	if dir != Downstream {
		return ot.PushFrame(ctx, frame, dir)
	}
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		ot.flushPlayback(ctx)
		return ot.PushFrame(ctx, frame, dir)
	case *frames.OutputAudioRawFrame:
		ot.enqueueAudio(f.Audio)
		return ot.PushFrame(ctx, frame, dir)
	case *frames.TTSAudioRawFrame:
		ot.enqueueAudio(f.Audio)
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
	default:
		return ot.PushFrame(ctx, frame, dir)
	}
}

func (ot *BaseOutputTransport) enqueueAudio(pcm []byte) {
	if len(pcm) == 0 {
		return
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
				_ = ot.PushFrame(ctx, frames.NewBotStartedSpeakingFrame(), Upstream)
				_ = ot.PushFrame(ctx, frames.NewBotStartedSpeakingFrame(), Downstream)
			}
			if ot.cfg.WriteAudio != nil {
				if err := ot.cfg.WriteAudio(ctx, chunk, ot.cfg.SampleRate, ot.cfg.NumChannels); err != nil && ctx.Err() == nil {
					_ = ot.PushError(ctx, "output transport write failed", err, false)
				}
			}
		}
	}
}
