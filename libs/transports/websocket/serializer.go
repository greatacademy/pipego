package websocket

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
)

// FrameSerializer converts PipeGo frames to and from WebSocket wire payloads.
type FrameSerializer interface {
	// Serialize encodes frame for transmission. Returns (payload, isBinary, ok, err).
	// If ok is false, the frame is not transmitted over the wire.
	Serialize(frame frames.Frame) (payload []byte, binary bool, ok bool, err error)
	// Deserialize decodes an incoming wire payload into a PipeGo frame.
	// Returning (nil, nil) ignores non-actionable protocol messages.
	Deserialize(payload []byte, binary bool) (frames.Frame, error)
}

// JSONSerializer serializes audio, text, and transport messages as JSON envelopes.
type JSONSerializer struct {
	SampleRate int
}

// RTVISerializer transmits TransportMessageFrames directly as raw RTVI JSON text
// frames and raw PCM16 audio as binary WebSocket frames (wire-compatible with
// Pipecat RTVI WebSocket clients and `pipego eval --bot-url`).
type RTVISerializer struct {
	SampleRate int
}

// Serialize encodes TransportMessageFrames as raw JSON and output audio as binary PCM16.
func (s RTVISerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.TransportMessageFrame:
		b, err := json.Marshal(f.Message)
		return b, false, true, err
	case *frames.TransportMessageUrgentFrame:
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

// Deserialize decodes binary PCM16 audio frames or raw JSON RTVI messages.
func (s RTVISerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	sr := s.SampleRate
	if sr <= 0 {
		sr = 16000
	}
	if binary {
		cp := make([]byte, len(payload))
		copy(cp, payload)
		return frames.NewInputAudioRawFrame(cp, sr, 1), nil
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	return frames.NewTransportMessageFrame(cp), nil
}

type jsonWire struct {
	Type       string `json:"type"`
	AudioB64   string `json:"audio,omitempty"`
	SampleRate int    `json:"sample_rate,omitempty"`
	Text       string `json:"text,omitempty"`
	Message    any    `json:"message,omitempty"`
}

// Serialize encodes output audio, text, and transport messages into JSON.
func (s JSONSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		b, err := json.Marshal(jsonWire{
			Type:       "audio",
			AudioB64:   base64.StdEncoding.EncodeToString(f.Audio),
			SampleRate: f.SampleRate,
		})
		return b, false, true, err
	case *frames.TTSAudioRawFrame:
		b, err := json.Marshal(jsonWire{
			Type:       "audio",
			AudioB64:   base64.StdEncoding.EncodeToString(f.Audio),
			SampleRate: f.SampleRate,
		})
		return b, false, true, err
	case *frames.TransportMessageFrame:
		b, err := json.Marshal(jsonWire{Type: "message", Message: f.Message})
		return b, false, true, err
	case *frames.TransportMessageUrgentFrame:
		b, err := json.Marshal(jsonWire{Type: "message", Message: f.Message})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes JSON audio, text, or transport message envelopes.
func (s JSONSerializer) Deserialize(payload []byte, _ bool) (frames.Frame, error) {
	var w jsonWire
	if err := json.Unmarshal(payload, &w); err != nil {
		return nil, err
	}
	switch w.Type {
	case "audio":
		raw, err := base64.StdEncoding.DecodeString(w.AudioB64)
		if err != nil {
			return nil, fmt.Errorf("decode audio base64: %w", err)
		}
		sr := w.SampleRate
		if sr <= 0 {
			sr = s.SampleRate
			if sr <= 0 {
				sr = 16000
			}
		}
		return frames.NewInputAudioRawFrame(raw, sr, 1), nil
	case "text":
		return frames.NewTextFrame(w.Text), nil
	case "message":
		return frames.NewTransportMessageFrame(w.Message), nil
	default:
		return nil, nil
	}
}

// TwilioSerializer implements the Twilio Media Streams WebSocket protocol (8kHz G.711 μ-law).
type TwilioSerializer struct {
	StreamSID       string
	InputSampleRate int
	Resampler       audio.Resampler
}

type twilioEvent struct {
	Event     string `json:"event"`
	StreamSID string `json:"streamSid,omitempty"`
	Media     *struct {
		Payload string `json:"payload"`
	} `json:"media,omitempty"`
	DTMF *struct {
		Digit string `json:"digit"`
	} `json:"dtmf,omitempty"`
}

// Serialize converts outbound audio to 8kHz μ-law Twilio media events and
// InterruptionFrames to Twilio clear events.
func (t *TwilioSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		b, err := json.Marshal(twilioEvent{Event: "clear", StreamSID: t.StreamSID})
		return b, false, true, err
	case *frames.OutputAudioRawFrame:
		return t.encodeAudio(f.Audio, f.SampleRate)
	case *frames.TTSAudioRawFrame:
		return t.encodeAudio(f.Audio, f.SampleRate)
	default:
		return nil, false, false, nil
	}
}

func (t *TwilioSerializer) encodeAudio(pcm []byte, sampleRate int) ([]byte, bool, bool, error) {
	resampler := t.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	pcm8k, err := resampler.Resample(pcm, sampleRate, 8000)
	if err != nil {
		return nil, false, false, err
	}
	ulaw := audio.EncodeULaw(pcm8k)
	ev := twilioEvent{
		Event:     "media",
		StreamSID: t.StreamSID,
		Media: &struct {
			Payload string `json:"payload"`
		}{Payload: base64.StdEncoding.EncodeToString(ulaw)},
	}
	b, err := json.Marshal(ev)
	return b, false, true, err
}

// Deserialize converts Twilio media/dtmf/stop events into PipeGo frames.
func (t *TwilioSerializer) Deserialize(payload []byte, _ bool) (frames.Frame, error) {
	var ev twilioEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	switch ev.Event {
	case "media":
		if ev.Media == nil {
			return nil, nil
		}
		ulaw, err := base64.StdEncoding.DecodeString(ev.Media.Payload)
		if err != nil {
			return nil, fmt.Errorf("decode twilio media: %w", err)
		}
		pcm8k := audio.DecodeULaw(ulaw)
		targetRate := t.InputSampleRate
		if targetRate <= 0 {
			targetRate = 16000
		}
		resampler := t.Resampler
		if resampler == nil {
			resampler = audio.LinearResampler{}
		}
		pcm, err := resampler.Resample(pcm8k, 8000, targetRate)
		if err != nil {
			return nil, err
		}
		return frames.NewInputAudioRawFrame(pcm, targetRate, 1), nil
	case "dtmf":
		if ev.DTMF != nil {
			return frames.NewInputDTMFFrame(ev.DTMF.Digit), nil
		}
		return nil, nil
	case "stop":
		return frames.NewEndFrame(), nil
	default:
		return nil, nil
	}
}

// TelnyxSerializer implements Telnyx Media Streaming (8kHz μ-law over JSON).
type TelnyxSerializer struct {
	StreamID        string
	InputSampleRate int
	Resampler       audio.Resampler
}

// Serialize encodes outbound audio and clear events in Telnyx wire format.
func (t *TelnyxSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	tw := TwilioSerializer{StreamSID: t.StreamID, InputSampleRate: t.InputSampleRate, Resampler: t.Resampler}
	return tw.Serialize(frame)
}

// Deserialize decodes Telnyx media/dtmf/stop events.
func (t *TelnyxSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	tw := TwilioSerializer{StreamSID: t.StreamID, InputSampleRate: t.InputSampleRate, Resampler: t.Resampler}
	return tw.Deserialize(payload, binary)
}

// PlivoSerializer implements Plivo Audio Streaming (8kHz μ-law over JSON).
type PlivoSerializer struct {
	StreamID        string
	InputSampleRate int
	Resampler       audio.Resampler
}

type plivoEvent struct {
	Event    string `json:"event"`
	StreamID string `json:"streamId,omitempty"`
	Media    *struct {
		Payload     string `json:"payload"`
		ContentType string `json:"contentType,omitempty"`
		SampleRate  int    `json:"sampleRate,omitempty"`
	} `json:"media,omitempty"`
}

// Serialize encodes outbound audio as Plivo playAudio events.
func (p *PlivoSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	switch f := frame.(type) {
	case *frames.InterruptionFrame:
		b, err := json.Marshal(plivoEvent{Event: "clearAudio", StreamID: p.StreamID})
		return b, false, true, err
	case *frames.OutputAudioRawFrame:
		return p.encodeAudio(f.Audio, f.SampleRate)
	case *frames.TTSAudioRawFrame:
		return p.encodeAudio(f.Audio, f.SampleRate)
	default:
		return nil, false, false, nil
	}
}

func (p *PlivoSerializer) encodeAudio(pcm []byte, sampleRate int) ([]byte, bool, bool, error) {
	resampler := p.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	pcm8k, err := resampler.Resample(pcm, sampleRate, 8000)
	if err != nil {
		return nil, false, false, err
	}
	ulaw := audio.EncodeULaw(pcm8k)
	ev := plivoEvent{
		Event:    "playAudio",
		StreamID: p.StreamID,
		Media: &struct {
			Payload     string `json:"payload"`
			ContentType string `json:"contentType,omitempty"`
			SampleRate  int    `json:"sampleRate,omitempty"`
		}{
			Payload:     base64.StdEncoding.EncodeToString(ulaw),
			ContentType: "audio/x-mulaw",
			SampleRate:  8000,
		},
	}
	b, err := json.Marshal(ev)
	return b, false, true, err
}

// Deserialize decodes Plivo media/stop events into PipeGo frames.
func (p *PlivoSerializer) Deserialize(payload []byte, _ bool) (frames.Frame, error) {
	var ev plivoEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	switch ev.Event {
	case "media":
		if ev.Media == nil {
			return nil, nil
		}
		ulaw, err := base64.StdEncoding.DecodeString(ev.Media.Payload)
		if err != nil {
			return nil, fmt.Errorf("decode plivo media: %w", err)
		}
		pcm8k := audio.DecodeULaw(ulaw)
		targetRate := p.InputSampleRate
		if targetRate <= 0 {
			targetRate = 16000
		}
		resampler := p.Resampler
		if resampler == nil {
			resampler = audio.LinearResampler{}
		}
		pcm, err := resampler.Resample(pcm8k, 8000, targetRate)
		if err != nil {
			return nil, err
		}
		return frames.NewInputAudioRawFrame(pcm, targetRate, 1), nil
	case "stop":
		return frames.NewEndFrame(), nil
	default:
		return nil, nil
	}
}
