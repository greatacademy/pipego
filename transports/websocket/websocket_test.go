package websocket_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
	wstransport "github.com/greatacademy/pipego/transports/websocket"
)

func TestTwilioAndPlivoSerializers(t *testing.T) {
	tone, err := audio.GenerateDTMF('9', 16000, 20*time.Millisecond)
	if err != nil {
		t.Fatalf("GenerateDTMF: %v", err)
	}

	tw := &wstransport.TwilioSerializer{StreamSID: "MZ123", InputSampleRate: 16000}
	wire, isBin, ok, err := tw.Serialize(frames.NewOutputAudioRawFrame(tone, 16000, 1))
	if err != nil || !ok || isBin {
		t.Fatalf("Twilio Serialize: ok=%v isBin=%v err=%v", ok, isBin, err)
	}
	got, err := tw.Deserialize(wire, false)
	if err != nil {
		t.Fatalf("Twilio Deserialize: %v", err)
	}
	af, ok := got.(*frames.InputAudioRawFrame)
	if !ok || af.SampleRate != 16000 || len(af.Audio) == 0 {
		t.Fatalf("unexpected Twilio frame: %#v", got)
	}

	pl := &wstransport.PlivoSerializer{StreamID: "PL456", InputSampleRate: 16000}
	pwire, _, pok, err := pl.Serialize(frames.NewTTSAudioRawFrame(tone, 16000, 1))
	if err != nil || !pok {
		t.Fatalf("Plivo Serialize: ok=%v err=%v", pok, err)
	}
	if !strings.Contains(string(pwire), `"playAudio"`) {
		t.Fatalf("expected playAudio event, got %s", pwire)
	}
}

func TestWebSocketTransportEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr, err := wstransport.Accept(w, r, wstransport.JSONSerializer{SampleRate: 16000}, nil)
		if err != nil {
			return
		}
		echo := pipeline.FuncProcessor("EchoAudio", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if af, ok := f.(*frames.InputAudioRawFrame); ok && dir == pipeline.Downstream {
				return bp.PushFrame(ctx, frames.NewOutputAudioRawFrame(af.Audio, af.SampleRate, af.NumChannels), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})
		p := pipeline.New(tr.Input(), echo, tr.Output())
		_ = p.Run(r.Context(), nil)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client, err := wstransport.Dial(t.Context(), wsURL, wstransport.JSONSerializer{SampleRate: 16000}, nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = client.Close(ws.StatusNormalClosure, "done") }()

	// Verify round-trip audio via client pipeline.
	received := make(chan []byte, 1)
	sink := pipeline.FuncProcessor("Sink", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if af, ok := f.(*frames.InputAudioRawFrame); ok && dir == pipeline.Downstream {
			received <- af.Audio
		}
		return bp.PushFrame(ctx, f, dir)
	})

	cp := pipeline.New(client.Input(), sink, client.Output())
	if err := cp.Start(t.Context()); err != nil {
		t.Fatalf("client Start: %v", err)
	}
	defer func() { _ = cp.Stop(context.Background()) }()

	payload := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	_ = cp.QueueFrame(t.Context(), frames.NewOutputAudioRawFrame(payload, 16000, 1), pipeline.Downstream)

	select {
	case got := <-received:
		if len(got) != len(payload) {
			t.Fatalf("got %d bytes, want %d", len(got), len(payload))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for echoed audio over websocket")
	}
}

type customVoiceSerializer struct {
	inputRate int
}

func (s customVoiceSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.OutputTransportMessageUrgentFrame:
		b, err := json.Marshal(f.Message)
		return b, false, true, err
	case *frames.OutputAudioRawFrame:
		return f.Audio, true, true, nil
	case *frames.TTSAudioRawFrame:
		return f.Audio, true, true, nil
	default:
		return nil, false, false, nil
	}
}

func (s customVoiceSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	if binary {
		cp := make([]byte, len(payload))
		copy(cp, payload)
		return frames.NewInputAudioRawFrame(cp, s.inputRate, 1), nil
	}
	var msg map[string]any
	if err := json.Unmarshal(payload, &msg); err != nil {
		return nil, err
	}
	return frames.NewTransportMessageFrame(msg), nil
}

func TestExternalConnCustomNonRTVISerializerAndUrgentFrame(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate host reverse proxy accepting the WebSocket before handing *ws.Conn to Pipego.
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		tr := wstransport.NewTransport(conn, customVoiceSerializer{inputRate: 16000})
		echo := pipeline.FuncProcessor("CustomVoice", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if _, ok := f.(*frames.StartFrame); ok && dir == pipeline.Downstream {
				_ = bp.PushFrame(ctx, frames.NewOutputTransportMessageUrgentFrame(map[string]any{"type": "ready", "sampleRate": 24000}), dir)
			}
			if af, ok := f.(*frames.InputAudioRawFrame); ok && dir == pipeline.Downstream {
				return bp.PushFrame(ctx, frames.NewTTSAudioRawFrame(af.Audio, 24000, 1), dir)
			}
			return bp.PushFrame(ctx, f, dir)
		})
		p := pipeline.New(tr.Input(), echo, tr.Output())
		_ = p.Run(r.Context(), nil)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := ws.Dial(t.Context(), wsURL, nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.Close(ws.StatusNormalClosure, "done") }()

	// 1. Expect JSON ready urgent message first.
	typ, data, err := conn.Read(t.Context())
	if err != nil {
		t.Fatalf("Read ready: %v", err)
	}
	if typ != ws.MessageText || !strings.Contains(string(data), `"type":"ready"`) {
		t.Fatalf("unexpected ready message: typ=%v data=%s", typ, data)
	}

	// 2. Send raw binary PCM16 and expect raw binary PCM16 echoed back (non-RTVI).
	pcm := []byte{10, 20, 30, 40, 50, 60}
	if err := conn.Write(t.Context(), ws.MessageBinary, pcm); err != nil {
		t.Fatalf("Write PCM: %v", err)
	}
	typ, got, err := conn.Read(t.Context())
	if err != nil {
		t.Fatalf("Read PCM: %v", err)
	}
	if typ != ws.MessageBinary || len(got) != len(pcm) {
		t.Fatalf("unexpected PCM reply: typ=%v len=%d", typ, len(got))
	}
}
