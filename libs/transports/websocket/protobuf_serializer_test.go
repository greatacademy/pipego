package websocket

import (
	"bytes"
	"testing"

	"github.com/greatacademy/pipego/libs/frames"
)

func TestProtobufSerializerPipecatWebSocketInterop(t *testing.T) {
	ser := ProtobufSerializer{SampleRate: 16000}

	// 1. AudioRawFrame round-trip (binary oneof field #2).
	pcm := []byte{1, 2, 3, 4, 5, 6}
	raw, isBin, ok, err := ser.Serialize(frames.NewTTSAudioRawFrame(pcm, 24000, 1))
	if err != nil || !ok || !isBin {
		t.Fatalf("Serialize audio: bin=%v ok=%v err=%v", isBin, ok, err)
	}
	f, err := ser.Deserialize(raw, true)
	if err != nil {
		t.Fatalf("Deserialize audio: %v", err)
	}
	af, ok := f.(*frames.InputAudioRawFrame)
	if !ok || !bytes.Equal(af.Audio, pcm) || af.SampleRate != 24000 || af.NumChannels != 1 {
		t.Fatalf("unexpected decoded audio frame: %+v", f)
	}

	// 2. MessageFrame round-trip (RTVI JSON in binary oneof field #4).
	raw, isBin, ok, err = ser.Serialize(frames.NewTransportMessageUrgentFrame(map[string]any{"label": "rtvi-ai", "type": "bot-ready"}))
	if err != nil || !ok || !isBin {
		t.Fatalf("Serialize message: bin=%v ok=%v err=%v", isBin, ok, err)
	}
	f, err = ser.Deserialize(raw, true)
	if err != nil {
		t.Fatalf("Deserialize message: %v", err)
	}
	mf, ok := f.(*frames.TransportMessageFrame)
	if !ok || !bytes.Contains(mf.Message.([]byte), []byte(`"bot-ready"`)) {
		t.Fatalf("unexpected decoded message frame: %#v", f)
	}

	// 3. InterruptionFrame round-trip (triggers browser flushAudioQueue() on barge-in).
	raw, isBin, ok, err = ser.Serialize(frames.NewInterruptionFrame())
	if err != nil || !ok || !isBin {
		t.Fatalf("Serialize interruption: bin=%v ok=%v err=%v", isBin, ok, err)
	}
	f, err = ser.Deserialize(raw, true)
	if err != nil {
		t.Fatalf("Deserialize interruption: %v", err)
	}
	if _, ok := f.(*frames.InterruptionFrame); !ok {
		t.Fatalf("expected *frames.InterruptionFrame, got %T", f)
	}

	// 4. TextFrame & TranscriptionFrame round-trip.
	raw, _, _, err = ser.Serialize(frames.NewTextFrame("hello proto"))
	if err != nil {
		t.Fatalf("Serialize text: %v", err)
	}
	f, err = ser.Deserialize(raw, true)
	if err != nil {
		t.Fatalf("Deserialize text: %v", err)
	}
	if tf, ok := f.(*frames.TextFrame); !ok || tf.Text != "hello proto" {
		t.Fatalf("unexpected text frame: %#v", f)
	}

	raw, _, _, err = ser.Serialize(frames.NewTranscriptionFrame("hi there", "user-1", "en"))
	if err != nil {
		t.Fatalf("Serialize transcription: %v", err)
	}
	f, err = ser.Deserialize(raw, true)
	if err != nil {
		t.Fatalf("Deserialize transcription: %v", err)
	}
	if tf, ok := f.(*frames.TranscriptionFrame); !ok || tf.Text != "hi there" || tf.UserID != "user-1" {
		t.Fatalf("unexpected transcription frame: %#v", f)
	}
}
