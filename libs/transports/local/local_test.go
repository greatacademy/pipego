package local_test

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/transports/local"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func TestLocalTransportLoopback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inPCM := bytes.Repeat([]byte{0x10, 0x20}, 320) // 640 bytes = 20ms at 16kHz
		outBuf := &syncBuffer{}
		tr := local.NewTransport(local.Config{
			Reader:        bytes.NewReader(inPCM),
			Writer:        outBuf,
			SampleRate:    16000,
			NumChannels:   1,
			ChunkDuration: 20 * time.Millisecond,
		})

		echo := pipeline.FuncProcessor("EchoAudio", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if af, ok := f.(*frames.InputAudioRawFrame); ok && dir == pipeline.Downstream {
				return bp.PushFrame(ctx, frames.NewOutputAudioRawFrame(af.Audio, af.SampleRate, af.NumChannels), pipeline.Downstream)
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(tr.Input(), echo, tr.Output())
		if err := p.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		_ = p.Stop(context.Background())

		if outBuf.Len() != len(inPCM) {
			t.Fatalf("written = %d bytes, want %d", outBuf.Len(), len(inPCM))
		}
	})
}
