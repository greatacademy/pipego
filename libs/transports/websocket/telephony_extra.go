package websocket

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
)

// VonageSerializer implements the Vonage Voice API WebSocket wire format:
// raw binary 16kHz PCM16 frames for audio and JSON text frames for DTMF/control.
type VonageSerializer struct {
	SampleRate int
	Resampler  audio.Resampler
}

// Serialize encodes output audio as binary PCM16 and InterruptionFrame as JSON clear.
func (s VonageSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	sr := s.SampleRate
	if sr <= 0 {
		sr = 16000
	}
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		pcm, err := resampler.Resample(f.Audio, f.SampleRate, sr)
		if err != nil {
			return nil, false, false, err
		}
		return pcm, true, true, nil
	case *frames.TTSAudioRawFrame:
		pcm, err := resampler.Resample(f.Audio, f.SampleRate, sr)
		if err != nil {
			return nil, false, false, err
		}
		return pcm, true, true, nil
	case *frames.InterruptionFrame:
		b, err := json.Marshal(map[string]string{"action": "clear"})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes Vonage binary PCM16 frames or JSON DTMF events.
func (s VonageSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	sr := s.SampleRate
	if sr <= 0 {
		sr = 16000
	}
	if binary {
		cp := make([]byte, len(payload))
		copy(cp, payload)
		return frames.NewInputAudioRawFrame(cp, sr, 1), nil
	}
	var ev struct {
		Event string `json:"event"`
		Digit string `json:"digit"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	if ev.Event == "dtmf" && ev.Digit != "" {
		return frames.NewInputDTMFFrame(ev.Digit), nil
	}
	return nil, nil
}

// GenesysSerializer implements the Genesys AudioHook WebSocket protocol:
// binary 8kHz G.711 μ-law audio and JSON control envelopes.
type GenesysSerializer struct {
	SessionID       string
	InputSampleRate int
	Resampler       audio.Resampler
}

// Serialize encodes output audio as binary 8kHz μ-law and InterruptionFrame as barge-in JSON.
func (s GenesysSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		return audio.EncodeULaw(pcm8), true, true, nil
	case *frames.TTSAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		return audio.EncodeULaw(pcm8), true, true, nil
	case *frames.InterruptionFrame:
		b, err := json.Marshal(map[string]any{
			"version": "2",
			"type":    "event",
			"id":      s.SessionID,
			"parameters": map[string]any{
				"entities": []map[string]any{{"type": "barge_in"}},
			},
		})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes Genesys AudioHook binary μ-law audio or JSON DTMF events.
func (s GenesysSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	inRate := s.InputSampleRate
	if inRate <= 0 {
		inRate = 16000
	}
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	if binary {
		pcm8 := audio.DecodeULaw(payload)
		pcm, err := resampler.Resample(pcm8, 8000, inRate)
		if err != nil {
			return nil, err
		}
		return frames.NewInputAudioRawFrame(pcm, inRate, 1), nil
	}
	var ev struct {
		Type       string `json:"type"`
		Parameters struct {
			Digit string `json:"digit"`
		} `json:"parameters"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	if ev.Type == "dtmf" && ev.Parameters.Digit != "" {
		return frames.NewInputDTMFFrame(ev.Parameters.Digit), nil
	}
	return nil, nil
}

// ExotelSerializer implements the Exotel Voicebot WebSocket protocol
// (JSON base64 8kHz PCM16 media + dtmf + clear).
type ExotelSerializer struct {
	StreamSID       string
	InputSampleRate int
	Resampler       audio.Resampler
}

// Serialize encodes output audio as Exotel JSON base64 8kHz PCM16 media events.
func (s ExotelSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		b, err := json.Marshal(map[string]any{
			"event":      "media",
			"stream_sid": s.StreamSID,
			"media":      map[string]string{"payload": base64.StdEncoding.EncodeToString(pcm8)},
		})
		return b, false, true, err
	case *frames.TTSAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		b, err := json.Marshal(map[string]any{
			"event":      "media",
			"stream_sid": s.StreamSID,
			"media":      map[string]string{"payload": base64.StdEncoding.EncodeToString(pcm8)},
		})
		return b, false, true, err
	case *frames.InterruptionFrame:
		b, err := json.Marshal(map[string]any{"event": "clear", "stream_sid": s.StreamSID})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes Exotel JSON media and dtmf events.
func (s ExotelSerializer) Deserialize(payload []byte, _ bool) (frames.Frame, error) {
	var ev struct {
		Event string `json:"event"`
		Media struct {
			Payload string `json:"payload"`
		} `json:"media"`
		DTMF struct {
			Digit string `json:"digit"`
		} `json:"dtmf"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	switch ev.Event {
	case "media":
		pcm8, err := base64.StdEncoding.DecodeString(ev.Media.Payload)
		if err != nil {
			return nil, fmt.Errorf("exotel decode media: %w", err)
		}
		inRate := s.InputSampleRate
		if inRate <= 0 {
			inRate = 16000
		}
		resampler := s.Resampler
		if resampler == nil {
			resampler = audio.LinearResampler{}
		}
		pcm, err := resampler.Resample(pcm8, 8000, inRate)
		if err != nil {
			return nil, err
		}
		return frames.NewInputAudioRawFrame(pcm, inRate, 1), nil
	case "dtmf":
		if ev.DTMF.Digit != "" {
			return frames.NewInputDTMFFrame(ev.DTMF.Digit), nil
		}
	}
	return nil, nil
}

// JambonzSerializer implements the Jambonz listen/stream WebSocket wire format
// (binary PCM16 audio + JSON killAudio/dtmf control messages).
type JambonzSerializer struct {
	SampleRate int
	Resampler  audio.Resampler
}

// Serialize encodes audio as binary PCM16 and InterruptionFrame as killAudio JSON.
func (s JambonzSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	sr := s.SampleRate
	if sr <= 0 {
		sr = 16000
	}
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		pcm, err := resampler.Resample(f.Audio, f.SampleRate, sr)
		if err != nil {
			return nil, false, false, err
		}
		return pcm, true, true, nil
	case *frames.TTSAudioRawFrame:
		pcm, err := resampler.Resample(f.Audio, f.SampleRate, sr)
		if err != nil {
			return nil, false, false, err
		}
		return pcm, true, true, nil
	case *frames.InterruptionFrame:
		b, err := json.Marshal(map[string]string{"type": "killAudio"})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes Jambonz binary PCM16 frames or JSON dtmf events.
func (s JambonzSerializer) Deserialize(payload []byte, binary bool) (frames.Frame, error) {
	sr := s.SampleRate
	if sr <= 0 {
		sr = 16000
	}
	if binary {
		cp := make([]byte, len(payload))
		copy(cp, payload)
		return frames.NewInputAudioRawFrame(cp, sr, 1), nil
	}
	var ev struct {
		Type  string `json:"type"`
		Digit string `json:"digit"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	if ev.Type == "dtmf" && ev.Digit != "" {
		return frames.NewInputDTMFFrame(ev.Digit), nil
	}
	return nil, nil
}

// AmazonConnectSerializer implements Amazon Connect Media Streams JSON + 8kHz μ-law encoding.
type AmazonConnectSerializer struct {
	ContactID       string
	InputSampleRate int
	Resampler       audio.Resampler
}

// Serialize encodes output audio as base64 8kHz μ-law JSON frames.
func (s AmazonConnectSerializer) Serialize(frame frames.Frame) ([]byte, bool, bool, error) {
	resampler := s.Resampler
	if resampler == nil {
		resampler = audio.LinearResampler{}
	}
	switch f := frame.(type) {
	case *frames.OutputAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		b, err := json.Marshal(map[string]any{
			"event":     "audio",
			"contactId": s.ContactID,
			"audio":     base64.StdEncoding.EncodeToString(audio.EncodeULaw(pcm8)),
		})
		return b, false, true, err
	case *frames.TTSAudioRawFrame:
		pcm8, err := resampler.Resample(f.Audio, f.SampleRate, 8000)
		if err != nil {
			return nil, false, false, err
		}
		b, err := json.Marshal(map[string]any{
			"event":     "audio",
			"contactId": s.ContactID,
			"audio":     base64.StdEncoding.EncodeToString(audio.EncodeULaw(pcm8)),
		})
		return b, false, true, err
	case *frames.InterruptionFrame:
		b, err := json.Marshal(map[string]any{"event": "clear", "contactId": s.ContactID})
		return b, false, true, err
	default:
		return nil, false, false, nil
	}
}

// Deserialize decodes Amazon Connect audio and dtmf events.
func (s AmazonConnectSerializer) Deserialize(payload []byte, _ bool) (frames.Frame, error) {
	var ev struct {
		Event string `json:"event"`
		Audio string `json:"audio"`
		Digit string `json:"digit"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, err
	}
	switch ev.Event {
	case "audio":
		ulaw, err := base64.StdEncoding.DecodeString(ev.Audio)
		if err != nil {
			return nil, fmt.Errorf("amazon connect decode audio: %w", err)
		}
		inRate := s.InputSampleRate
		if inRate <= 0 {
			inRate = 16000
		}
		resampler := s.Resampler
		if resampler == nil {
			resampler = audio.LinearResampler{}
		}
		pcm, err := resampler.Resample(audio.DecodeULaw(ulaw), 8000, inRate)
		if err != nil {
			return nil, err
		}
		return frames.NewInputAudioRawFrame(pcm, inRate, 1), nil
	case "dtmf":
		if ev.Digit != "" {
			return frames.NewInputDTMFFrame(ev.Digit), nil
		}
	}
	return nil, nil
}
