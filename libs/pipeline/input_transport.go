package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

// InputTransportConfig configures a BaseInputTransport's audio/video ingestion,
// echo-gating while the bot is speaking, and video frame rate throttling.
type InputTransportConfig struct {
	SampleRate         int
	NumChannels        int
	MuteWhileBotSpeaks bool
	VideoInMaxFPS      float64
	OnAudioFrame       func(ctx context.Context, frame *frames.InputAudioRawFrame)
	OnVideoFrame       func(ctx context.Context, frame *frames.InputImageRawFrame)
}

// BaseInputTransport is the common base processor for inbound media transports.
// It tracks bot-speaking state (for optional half-duplex echo gating), throttles
// inbound video frames to VideoInMaxFPS, and injects audio/video/DTMF frames
// cleanly into the downstream pipeline.
type BaseInputTransport struct {
	*BaseProcessor
	cfg InputTransportConfig

	mu            sync.Mutex
	botSpeaking   bool
	lastVideoTime time.Time
}

// NewBaseInputTransport creates a BaseInputTransport processor.
func NewBaseInputTransport(name string, cfg InputTransportConfig) *BaseInputTransport {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.NumChannels <= 0 {
		cfg.NumChannels = 1
	}
	it := &BaseInputTransport{cfg: cfg}
	it.BaseProcessor = NewBaseProcessor(name, it.handleFrame)
	return it
}

// IsBotSpeaking reports whether the transport has observed BotStartedSpeakingFrame.
func (it *BaseInputTransport) IsBotSpeaking() bool {
	it.mu.Lock()
	defer it.mu.Unlock()
	return it.botSpeaking
}

// PushAudio injects raw PCM16 audio into the pipeline, dropping it when
// MuteWhileBotSpeaks is enabled and the bot is currently speaking.
func (it *BaseInputTransport) PushAudio(ctx context.Context, pcm []byte, sampleRate, numChannels int) error {
	if len(pcm) == 0 {
		return nil
	}
	it.mu.Lock()
	muted := it.cfg.MuteWhileBotSpeaks && it.botSpeaking
	it.mu.Unlock()
	if muted {
		return nil
	}
	if sampleRate <= 0 {
		sampleRate = it.cfg.SampleRate
	}
	if numChannels <= 0 {
		numChannels = it.cfg.NumChannels
	}
	af := frames.NewInputAudioRawFrame(pcm, sampleRate, numChannels)
	if it.cfg.OnAudioFrame != nil {
		it.cfg.OnAudioFrame(ctx, af)
	}
	return it.PushFrame(ctx, af, Downstream)
}

// PushVideo injects an inbound video/image frame, applying VideoInMaxFPS throttling
// (equivalent to Pipecat's VideoInSampler).
func (it *BaseInputTransport) PushVideo(ctx context.Context, data []byte, width, height int, format string) error {
	if len(data) == 0 {
		return nil
	}
	if it.cfg.VideoInMaxFPS > 0 {
		minInterval := time.Duration(float64(time.Second) / it.cfg.VideoInMaxFPS)
		now := time.Now()
		it.mu.Lock()
		if !it.lastVideoTime.IsZero() && now.Sub(it.lastVideoTime) < minInterval {
			it.mu.Unlock()
			return nil
		}
		it.lastVideoTime = now
		it.mu.Unlock()
	}
	vf := frames.NewInputImageRawFrame(data, width, height, format)
	if it.cfg.OnVideoFrame != nil {
		it.cfg.OnVideoFrame(ctx, vf)
	}
	return it.PushFrame(ctx, vf, Downstream)
}

// PushDTMF injects a keypad tone frame downstream.
func (it *BaseInputTransport) PushDTMF(ctx context.Context, digit string) error {
	return it.PushFrame(ctx, frames.NewInputDTMFFrame(digit), Downstream)
}

func (it *BaseInputTransport) handleFrame(ctx context.Context, frame frames.Frame, dir Direction) error {
	switch frame.(type) {
	case *frames.BotStartedSpeakingFrame:
		it.mu.Lock()
		it.botSpeaking = true
		it.mu.Unlock()
	case *frames.BotStoppedSpeakingFrame:
		it.mu.Lock()
		it.botSpeaking = false
		it.mu.Unlock()
	}
	return it.PushFrame(ctx, frame, dir)
}
