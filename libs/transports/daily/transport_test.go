package daily

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDailyRESTClientAndTransport(t *testing.T) {
	ctx := context.Background()
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/v1/rooms" {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"id":"r1","name":"demo","url":"https://team.daily.co/demo","privacy":"public"}`)),
					Header:     make(http.Header),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewBufferString(`{"token":"tok_123"}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	rc := NewRESTClient("key_test", "https://api.daily.co/v1", hc)
	room, err := rc.CreateRoom(ctx, CreateRoomParams{Name: "demo"})
	if err != nil || room.Name != "demo" {
		t.Fatalf("CreateRoom: room=%+v err=%v", room, err)
	}
	tok, err := rc.CreateMeetingToken(ctx, MeetingTokenParams{RoomName: "demo", IsOwner: true})
	if err != nil || tok != "tok_123" {
		t.Fatalf("CreateMeetingToken: tok=%q err=%v", tok, err)
	}

	var joined string
	tr := NewTransport(Config{
		AudioInEnabled:  true,
		AudioOutEnabled: true,
		VideoInEnabled:  true,
		VideoOutEnabled: true,
		SampleRate:      16000,
		OnParticipantIn: func(id string) { joined = id },
	})

	var outMu sync.Mutex
	var sent []WirePacket
	tr.SetPacketSink(func(pkt WirePacket) error {
		outMu.Lock()
		sent = append(sent, pkt)
		outMu.Unlock()
		return nil
	})

	hIn, err := pipeline.NewHarness(ctx, tr.Input())
	if err != nil {
		t.Fatalf("hIn: %v", err)
	}
	defer func() { _ = hIn.Close() }()

	hOut, err := pipeline.NewHarness(ctx, tr.Output())
	if err != nil {
		t.Fatalf("hOut: %v", err)
	}
	defer func() { _ = hOut.Close() }()

	_ = tr.IngestPacket(ctx, WirePacket{Type: "participant-joined", ParticipantID: "p-42"})
	_ = tr.IngestPacket(ctx, WirePacket{
		Type:       "audio",
		SampleRate: 16000,
		Channels:   1,
		DataBase64: base64.StdEncoding.EncodeToString(make([]byte, 640)),
	})
	time.Sleep(25 * time.Millisecond)
	if joined != "p-42" || len(hIn.Downstream()) == 0 {
		t.Fatalf("expected participant join and inbound audio frame, joined=%q frames=%d", joined, len(hIn.Downstream()))
	}

	_ = hOut.Push(ctx, frames.NewOutputAudioRawFrame(make([]byte, 640), 16000, 1))
	_ = hOut.Push(ctx, frames.NewTransportMessageFrame(map[string]any{"hello": "daily"}))
	time.Sleep(45 * time.Millisecond)

	outMu.Lock()
	n := len(sent)
	outMu.Unlock()
	if n < 2 {
		t.Fatalf("expected outbound audio and app-message packets, got %d", n)
	}
}
