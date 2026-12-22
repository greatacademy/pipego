package websocket

import (
	"encoding/json"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/greatacademy/pipego/libs/frames"
)

// ProtobufSerializer implements the exact Protobuf wire contract used by
// Pipecat's official `@pipecat-ai/websocket-transport` default `ProtobufFrameSerializer`
// (`proto/frames.proto`: TextFrame=1, AudioRawFrame=2, TranscriptionFrame=3,
// MessageFrame=4, InterruptionFrame=5).
//
// Emitting InterruptionFrame causes browser clients to flush buffered bot audio
// immediately on user barge-in.
type ProtobufSerializer struct {
	SampleRate int
}

// Serialize encodes PipeGo frames into Pipecat's binary Protobuf Frame envelope.
func (s ProtobufSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		sr := f.SampleRate
		if sr <= 0 {
			sr = s.defaultSampleRate()
		}
		ch := f.NumChannels
		if ch <= 0 {
			ch = 1
		}
		sub := encodeAudioRawFrame(f.ID(), f.Name(), f.Audio, uint32(sr), uint32(ch))
		return wrapOneof(2, sub), true, true, nil

	case *frames.TTSAudioRawFrame:
		sr := f.SampleRate
		if sr <= 0 {
			sr = s.defaultSampleRate()
		}
		ch := f.NumChannels
		if ch <= 0 {
			ch = 1
		}
		sub := encodeAudioRawFrame(f.ID(), f.Name(), f.Audio, uint32(sr), uint32(ch))
		return wrapOneof(2, sub), true, true, nil

	case *frames.TransportMessageFrame:
		raw, err := marshalMessageData(f.Message)
		if err != nil {
			return nil, false, false, err
		}
		sub := protowire.AppendTag(nil, 1, protowire.BytesType)
		sub = protowire.AppendString(sub, raw)
		return wrapOneof(4, sub), true, true, nil

	case *frames.TransportMessageUrgentFrame:
		raw, err := marshalMessageData(f.Message)
		if err != nil {
			return nil, false, false, err
		}
		sub := protowire.AppendTag(nil, 1, protowire.BytesType)
		sub = protowire.AppendString(sub, raw)
		return wrapOneof(4, sub), true, true, nil

	case *frames.InterruptionFrame:
		sub := encodeIDName(f.ID(), f.Name())
		return wrapOneof(5, sub), true, true, nil

	case *frames.TextFrame:
		sub := encodeIDName(f.ID(), f.Name())
		sub = protowire.AppendTag(sub, 3, protowire.BytesType)
		sub = protowire.AppendString(sub, f.Text)
		return wrapOneof(1, sub), true, true, nil

	case *frames.LLMTextFrame:
		sub := encodeIDName(f.ID(), f.Name())
		sub = protowire.AppendTag(sub, 3, protowire.BytesType)
		sub = protowire.AppendString(sub, f.Text)
		return wrapOneof(1, sub), true, true, nil

	case *frames.TranscriptionFrame:
		sub := encodeIDName(f.ID(), f.Name())
		sub = protowire.AppendTag(sub, 3, protowire.BytesType)
		sub = protowire.AppendString(sub, f.Text)
		if f.UserID != "" {
			sub = protowire.AppendTag(sub, 4, protowire.BytesType)
			sub = protowire.AppendString(sub, f.UserID)
		}
		return wrapOneof(3, sub), true, true, nil

	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes a binary Pipecat Protobuf Frame envelope into a PipeGo frame.
func (s ProtobufSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	if !binary {
		// Fall back gracefully if a client sends raw JSON text RTVI messages.
		cp := append([]byte(nil), payload...)
		return frames.NewTransportMessageFrame(cp), nil
	}
	if len(payload) == 0 {
		return nil, nil
	}
	b := payload
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]
		if typ != protowire.BytesType {
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return nil, protowire.ParseError(vn)
			}
			b = b[vn:]
			continue
		}
		sub, vn := protowire.ConsumeBytes(b)
		if vn < 0 {
			return nil, protowire.ParseError(vn)
		}
		b = b[vn:]

		switch int32(num) {
		case 1: // TextFrame
			text, err := decodeTextFrame(sub)
			if err != nil {
				return nil, err
			}
			return frames.NewTextFrame(text), nil
		case 2: // AudioRawFrame
			pcm, sr, ch, err := decodeAudioRawFrame(sub)
			if err != nil {
				return nil, err
			}
			if sr <= 0 {
				sr = s.defaultSampleRate()
			}
			if ch <= 0 {
				ch = 1
			}
			return frames.NewInputAudioRawFrame(pcm, sr, ch), nil
		case 3: // TranscriptionFrame
			text, userID, err := decodeTranscriptionFrame(sub)
			if err != nil {
				return nil, err
			}
			return frames.NewTranscriptionFrame(text, userID, ""), nil
		case 4: // MessageFrame (RTVI JSON)
			data, err := decodeMessageFrame(sub)
			if err != nil {
				return nil, err
			}
			return frames.NewTransportMessageFrame([]byte(data)), nil
		case 5: // InterruptionFrame
			return frames.NewInterruptionFrame(), nil
		}
	}
	return nil, errors.New("empty or unknown protobuf frame oneof")
}

func (s ProtobufSerializer) defaultSampleRate() int {
	if s.SampleRate > 0 {
		return s.SampleRate
	}
	return 16000
}

func wrapOneof(fieldNum protowire.Number, sub []byte) []byte {
	out := protowire.AppendTag(nil, fieldNum, protowire.BytesType)
	return protowire.AppendBytes(out, sub)
}

func encodeIDName(id uint64, name string) []byte {
	var b []byte
	if id != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, id)
	}
	if name != "" {
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, name)
	}
	return b
}

func encodeAudioRawFrame(id uint64, name string, audio []byte, sr, ch uint32) []byte {
	b := encodeIDName(id, name)
	if len(audio) > 0 {
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, audio)
	}
	if sr != 0 {
		b = protowire.AppendTag(b, 4, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(sr))
	}
	if ch != 0 {
		b = protowire.AppendTag(b, 5, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(ch))
	}
	return b
}

func marshalMessageData(msg any) (string, error) {
	switch v := msg.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return "", fmt.Errorf("marshal protobuf message data: %w", err)
		}
		return string(raw), nil
	}
}

func decodeTextFrame(b []byte) (string, error) {
	var text string
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		b = b[n:]
		if num == 3 && typ == protowire.BytesType {
			v, vn := protowire.ConsumeString(b)
			if vn < 0 {
				return "", protowire.ParseError(vn)
			}
			text = v
			b = b[vn:]
		} else {
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return "", protowire.ParseError(vn)
			}
			b = b[vn:]
		}
	}
	return text, nil
}

func decodeAudioRawFrame(b []byte) (pcm []byte, sr, ch int, err error) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, 0, 0, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 3 && typ == protowire.BytesType:
			v, vn := protowire.ConsumeBytes(b)
			if vn < 0 {
				return nil, 0, 0, protowire.ParseError(vn)
			}
			pcm = append([]byte(nil), v...)
			b = b[vn:]
		case num == 4 && typ == protowire.VarintType:
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return nil, 0, 0, protowire.ParseError(vn)
			}
			sr = int(v)
			b = b[vn:]
		case num == 5 && typ == protowire.VarintType:
			v, vn := protowire.ConsumeVarint(b)
			if vn < 0 {
				return nil, 0, 0, protowire.ParseError(vn)
			}
			ch = int(v)
			b = b[vn:]
		default:
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return nil, 0, 0, protowire.ParseError(vn)
			}
			b = b[vn:]
		}
	}
	return pcm, sr, ch, nil
}

func decodeTranscriptionFrame(b []byte) (text, userID string, err error) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", "", protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 3 && typ == protowire.BytesType:
			v, vn := protowire.ConsumeString(b)
			if vn < 0 {
				return "", "", protowire.ParseError(vn)
			}
			text = v
			b = b[vn:]
		case num == 4 && typ == protowire.BytesType:
			v, vn := protowire.ConsumeString(b)
			if vn < 0 {
				return "", "", protowire.ParseError(vn)
			}
			userID = v
			b = b[vn:]
		default:
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return "", "", protowire.ParseError(vn)
			}
			b = b[vn:]
		}
	}
	return text, userID, nil
}

func decodeMessageFrame(b []byte) (string, error) {
	var data string
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			v, vn := protowire.ConsumeString(b)
			if vn < 0 {
				return "", protowire.ParseError(vn)
			}
			data = v
			b = b[vn:]
		} else {
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return "", protowire.ParseError(vn)
			}
			b = b[vn:]
		}
	}
	return data, nil
}
