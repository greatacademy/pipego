package websocket

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

const defaultBotStopThreshold = 200 * time.Millisecond

// TransportOption configures a WebSocket Transport.
type TransportOption func(*transportConfig)

type transportConfig struct {
	stopThreshold time.Duration
}

// WithStopThreshold configures the quiet window after the estimated playback end
// of outbound audio before BotStoppedSpeakingFrame is emitted (default 200ms).
func WithStopThreshold(d time.Duration) TransportOption {
	return func(c *transportConfig) {
		if d > 0 {
			c.stopThreshold = d
		}
	}
}

// Transport connects a WebSocket connection to a Pipego pipeline via Input and Output processors.
type Transport struct {
	serializer FrameSerializer

	mu   sync.Mutex
	conn *ws.Conn

	input  *inputProcessor
	output *outputProcessor
}

// NewTransport constructs a WebSocket Transport wrapping conn with serializer.
// If serializer is nil, JSONSerializer is used.
func NewTransport(conn *ws.Conn, serializer FrameSerializer, opts ...TransportOption) *Transport {
	if serializer == nil {
		serializer = JSONSerializer{SampleRate: 16000}
	}
	cfg := transportConfig{
		stopThreshold: defaultBotStopThreshold,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	t := &Transport{
		serializer: serializer,
		conn:       conn,
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("WebSocketInput", t.input.handleFrame)

	t.output = &outputProcessor{transport: t}
	t.output.BaseProcessor = pipeline.NewBaseProcessor("WebSocketOutput", t.output.handleFrame)
	t.output.speech = newBotSpeechTracker(cfg.stopThreshold, func(ctx context.Context, f frames.Frame) {
		_ = t.output.PushFrame(ctx, f, pipeline.Upstream)
		_ = t.output.PushFrame(ctx, f, pipeline.Downstream)
	})
	return t
}

// Accept upgrades an HTTP request to a WebSocket connection and returns a Transport.
func Accept(w http.ResponseWriter, r *http.Request, serializer FrameSerializer, opts *ws.AcceptOptions, trOpts ...TransportOption) (*Transport, error) {
	conn, err := ws.Accept(w, r, opts)
	if err != nil {
		return nil, err
	}
	return NewTransport(conn, serializer, trOpts...), nil
}

// Dial connects to a WebSocket server at url and returns a Transport.
func Dial(ctx context.Context, url string, serializer FrameSerializer, opts *ws.DialOptions, trOpts ...TransportOption) (*Transport, error) {
	conn, _, err := ws.Dial(ctx, url, opts)
	if err != nil {
		return nil, err
	}
	return NewTransport(conn, serializer, trOpts...), nil
}

// Input returns the pipeline processor that reads frames from the WebSocket.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the pipeline processor that writes frames to the WebSocket.
func (t *Transport) Output() pipeline.Processor { return t.output }

// IsBotSpeaking reports whether outbound audio is currently considered playing on the client.
func (t *Transport) IsBotSpeaking() bool {
	return t.output.speech.isSpeaking()
}

// Close closes the underlying WebSocket connection.
func (t *Transport) Close(code ws.StatusCode, reason string) error {
	t.mu.Lock()
	conn := t.conn
	t.conn = nil
	t.mu.Unlock()
	if conn == nil {
		return nil
	}
	return conn.Close(code, reason)
}

func (t *Transport) connection() *ws.Conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.conn
}

type inputProcessor struct {
	*pipeline.BaseProcessor
	transport  *Transport
	mu         sync.Mutex
	readCancel context.CancelFunc
}

func (in *inputProcessor) Start(ctx context.Context) error {
	if err := in.BaseProcessor.Start(ctx); err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	in.mu.Lock()
	in.readCancel = cancel
	in.mu.Unlock()
	in.Go(func() {
		in.readLoop(rctx)
	})
	return nil
}

func (in *inputProcessor) Stop(ctx context.Context) error {
	in.mu.Lock()
	cancel := in.readCancel
	in.readCancel = nil
	in.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return in.BaseProcessor.Stop(ctx)
}

func (in *inputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return in.PushFrame(ctx, frame, dir)
}

func (in *inputProcessor) readLoop(ctx context.Context) {
	for {
		conn := in.transport.connection()
		if conn == nil {
			return
		}
		typ, data, err := conn.Read(ctx)
		if err != nil {
			if !errors.Is(err, context.Canceled) && ws.CloseStatus(err) == -1 {
				_ = in.PushError(ctx, "websocket read failed", err, false)
			}
			_ = in.PushFrame(context.Background(), frames.NewEndFrame(), pipeline.Downstream)
			return
		}
		frame, err := in.transport.serializer.Deserialize(data, typ == ws.MessageBinary)
		if err != nil {
			_ = in.PushError(ctx, "websocket deserialize failed", err, false)
			continue
		}
		if frame != nil {
			_ = in.PushFrame(ctx, frame, pipeline.Downstream)
		}
	}
}

type outputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
	writeMu   sync.Mutex
	speech    *botSpeechTracker
}

func (out *outputProcessor) Stop(ctx context.Context) error {
	out.speech.stopSpeaking(ctx, true)
	return out.BaseProcessor.Stop(ctx)
}

func (out *outputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		switch frame.(type) {
		case *frames.InterruptionFrame:
			out.speech.stopSpeaking(ctx, false)
			return out.PushFrame(ctx, frame, dir)
		case *frames.EndFrame:
			out.speech.stopSpeaking(ctx, false)
			_ = out.transport.Close(ws.StatusNormalClosure, "pipeline ended")
			return out.PushFrame(ctx, frame, dir)
		}

		payload, isBin, ok, err := out.transport.serializer.Serialize(frame)
		if err != nil {
			return err
		}
		if ok {
			if numBytes, sr, ch, isAudio := audioFrameMeta(frame); isAudio {
				out.speech.onAudio(ctx, numBytes, sr, ch)
			}
			if conn := out.transport.connection(); conn != nil {
				msgType := ws.MessageText
				if isBin {
					msgType = ws.MessageBinary
				}
				out.writeMu.Lock()
				werr := conn.Write(ctx, msgType, payload)
				out.writeMu.Unlock()
				if werr != nil {
					return werr
				}
			}
		}
	}
	return out.PushFrame(ctx, frame, dir)
}

func audioFrameMeta(frame frames.Frame) (numBytes, sampleRate, numChannels int, ok bool) {
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		if len(f.Audio) > 0 {
			return len(f.Audio), f.SampleRate, f.NumChannels, true
		}
	case *frames.TTSAudioRawFrame:
		if len(f.Audio) > 0 {
			return len(f.Audio), f.SampleRate, f.NumChannels, true
		}
	}
	return 0, 0, 0, false
}

func pcmDuration(numBytes, sampleRate, numChannels int) time.Duration {
	if numBytes <= 0 || sampleRate <= 0 {
		return 0
	}
	if numChannels <= 0 {
		numChannels = 1
	}
	bytesPerSec := int64(sampleRate) * int64(numChannels) * 2
	if bytesPerSec <= 0 {
		return 0
	}
	return time.Duration(int64(numBytes) * int64(time.Second) / bytesPerSec)
}

// botSpeechTracker tracks estimated client playback duration for outbound audio
// chunks and emits BotStartedSpeakingFrame / BotStoppedSpeakingFrame both
// upstream and downstream, cancelling immediately on InterruptionFrame or Stop.
type botSpeechTracker struct {
	stopThreshold time.Duration
	emit          func(ctx context.Context, f frames.Frame)

	mu          sync.Mutex
	speaking    bool
	closed      bool
	playbackEnd time.Time
	timer       *time.Timer
	gen         uint64
}

func newBotSpeechTracker(stopThreshold time.Duration, emit func(ctx context.Context, f frames.Frame)) *botSpeechTracker {
	if stopThreshold <= 0 {
		stopThreshold = defaultBotStopThreshold
	}
	return &botSpeechTracker{
		stopThreshold: stopThreshold,
		emit:          emit,
	}
}

func (t *botSpeechTracker) isSpeaking() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.speaking
}

func (t *botSpeechTracker) onAudio(ctx context.Context, numBytes, sampleRate, numChannels int) {
	dur := pcmDuration(numBytes, sampleRate, numChannels)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	startedNow := !t.speaking
	t.speaking = true
	if t.playbackEnd.Before(now) {
		t.playbackEnd = now
	}
	t.playbackEnd = t.playbackEnd.Add(dur)
	delay := time.Until(t.playbackEnd) + t.stopThreshold
	if delay < t.stopThreshold {
		delay = t.stopThreshold
	}
	t.gen++
	myGen := t.gen
	if t.timer != nil {
		t.timer.Stop()
	}
	t.timer = time.AfterFunc(delay, func() {
		t.onTimerFired(myGen)
	})
	t.mu.Unlock()

	if startedNow && t.emit != nil {
		t.emit(ctx, frames.NewBotStartedSpeakingFrame())
	}
}

func (t *botSpeechTracker) onTimerFired(gen uint64) {
	t.mu.Lock()
	if t.closed || !t.speaking || t.gen != gen {
		t.mu.Unlock()
		return
	}
	t.speaking = false
	t.playbackEnd = time.Time{}
	t.timer = nil
	t.mu.Unlock()

	if t.emit != nil {
		t.emit(context.Background(), frames.NewBotStoppedSpeakingFrame())
	}
}

func (t *botSpeechTracker) stopSpeaking(ctx context.Context, closing bool) {
	t.mu.Lock()
	if closing {
		t.closed = true
	}
	t.gen++
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	wasSpeaking := t.speaking
	t.speaking = false
	t.playbackEnd = time.Time{}
	t.mu.Unlock()

	if wasSpeaking && !closing && t.emit != nil {
		t.emit(ctx, frames.NewBotStoppedSpeakingFrame())
	}
}
