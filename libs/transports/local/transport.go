package local

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Config configures a pure-Go local stream audio transport.
type Config struct {
	Reader        io.Reader
	Writer        io.Writer
	SampleRate    int
	NumChannels   int
	ChunkDuration time.Duration
}

// Transport reads PCM16 audio from Config.Reader into Input() and writes paced
// outbound PCM16 audio from Output() to Config.Writer.
type Transport struct {
	cfg    Config
	input  *inputProcessor
	output *pipeline.BaseOutputTransport
}

type inputProcessor struct {
	*pipeline.BaseProcessor
	tr         *Transport
	mu         sync.Mutex
	readCancel context.CancelFunc
}

// NewTransport creates a pure-Go local audio Transport.
func NewTransport(cfg Config) *Transport {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.NumChannels <= 0 {
		cfg.NumChannels = 1
	}
	if cfg.ChunkDuration <= 0 {
		cfg.ChunkDuration = 20 * time.Millisecond
	}
	t := &Transport{cfg: cfg}
	t.input = &inputProcessor{tr: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("LocalInput", t.input.handleFrame)
	t.output = pipeline.NewBaseOutputTransport("LocalOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.SampleRate,
		NumChannels:   cfg.NumChannels,
		ChunkDuration: cfg.ChunkDuration,
		WriteAudio: func(_ context.Context, pcm []byte, _, _ int) error {
			if cfg.Writer == nil {
				return nil
			}
			_, err := cfg.Writer.Write(pcm)
			return err
		},
	})
	return t
}

// Input returns the inbound local audio processor.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the paced outbound local audio processor.
func (t *Transport) Output() pipeline.Processor { return t.output }

func (p *inputProcessor) Start(ctx context.Context) error {
	if err := p.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	if p.tr.cfg.Reader != nil {
		rctx, cancel := context.WithCancel(ctx)
		p.mu.Lock()
		p.readCancel = cancel
		p.mu.Unlock()
		p.Go(func() { p.readLoop(rctx) })
	}
	return nil
}

func (p *inputProcessor) Stop(ctx context.Context) error {
	p.mu.Lock()
	cancel := p.readCancel
	p.readCancel = nil
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return p.BaseProcessor.Stop(ctx)
}

func (p *inputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return p.PushFrame(ctx, frame, dir)
}

func (p *inputProcessor) readLoop(ctx context.Context) {
	chunkSize := int(float64(p.tr.cfg.SampleRate*p.tr.cfg.NumChannels*2) * p.tr.cfg.ChunkDuration.Seconds())
	if chunkSize < 2 {
		chunkSize = 640
	}
	buf := make([]byte, chunkSize)
	for {
		if ctx.Err() != nil {
			return
		}
		n, err := p.tr.cfg.Reader.Read(buf)
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			_ = p.PushFrame(ctx, frames.NewInputAudioRawFrame(cp, p.tr.cfg.SampleRate, p.tr.cfg.NumChannels), pipeline.Downstream)
		}
		if err != nil {
			return
		}
	}
}
