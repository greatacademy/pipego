package websocket

import (
	"context"
	"errors"
	"net/http"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Transport connects a WebSocket connection to a PipeGo pipeline via Input and Output processors.
type Transport struct {
	serializer FrameSerializer

	mu   sync.Mutex
	conn *ws.Conn

	input  *inputProcessor
	output *outputProcessor
}

// NewTransport constructs a WebSocket Transport wrapping conn with serializer.
// If serializer is nil, JSONSerializer is used.
func NewTransport(conn *ws.Conn, serializer FrameSerializer) *Transport {
	if serializer == nil {
		serializer = JSONSerializer{SampleRate: 16000}
	}
	t := &Transport{
		serializer: serializer,
		conn:       conn,
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("WebSocketInput", t.input.handleFrame)

	t.output = &outputProcessor{transport: t}
	t.output.BaseProcessor = pipeline.NewBaseProcessor("WebSocketOutput", t.output.handleFrame)
	return t
}

// Accept upgrades an HTTP request to a WebSocket connection and returns a Transport.
func Accept(w http.ResponseWriter, r *http.Request, serializer FrameSerializer, opts *ws.AcceptOptions) (*Transport, error) {
	conn, err := ws.Accept(w, r, opts)
	if err != nil {
		return nil, err
	}
	return NewTransport(conn, serializer), nil
}

// Dial connects to a WebSocket server at url and returns a Transport.
func Dial(ctx context.Context, url string, serializer FrameSerializer, opts *ws.DialOptions) (*Transport, error) {
	conn, _, err := ws.Dial(ctx, url, opts)
	if err != nil {
		return nil, err
	}
	return NewTransport(conn, serializer), nil
}

// Input returns the pipeline processor that reads frames from the WebSocket.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the pipeline processor that writes frames to the WebSocket.
func (t *Transport) Output() pipeline.Processor { return t.output }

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
}

func (out *outputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		if _, isEnd := frame.(*frames.EndFrame); isEnd {
			_ = out.transport.Close(ws.StatusNormalClosure, "pipeline ended")
			return out.PushFrame(ctx, frame, dir)
		}
		payload, isBin, ok, err := out.transport.serializer.Serialize(frame)
		if err != nil {
			return err
		}
		if ok {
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
