package rtvi

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Label is the wire protocol label for RTVI v1 messages.
const Label = "rtvi-ai"

// Message is the standard RTVI envelope exchanged with web/mobile clients.
type Message struct {
	Label string `json:"label"`
	ID    string `json:"id,omitempty"`
	Type  string `json:"type"`
	Data  any    `json:"data,omitempty"`
}

// NewMessage constructs an RTVI Message with the standard Label.
func NewMessage(msgType string, data any) Message {
	return Message{Label: Label, Type: msgType, Data: data}
}

// Processor handles incoming RTVI client messages (e.g. client-ready, send-text,
// llm-function-call-result) carried in TransportMessageFrames and emits
// corresponding pipeline frames.
type Processor struct {
	*pipeline.BaseProcessor
	onClientReady func(ctx context.Context) error
}

// NewProcessor creates an RTVIProcessor.
func NewProcessor(onClientReady func(ctx context.Context) error) *Processor {
	rp := &Processor{onClientReady: onClientReady}
	rp.BaseProcessor = pipeline.NewBaseProcessor("RTVIProcessor", rp.handleFrame)
	return rp
}

func (rp *Processor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return rp.PushFrame(ctx, frame, dir)
	}

	var raw any
	switch f := frame.(type) {
	case *frames.TransportMessageFrame:
		raw = f.Message
	case *frames.TransportMessageUrgentFrame:
		raw = f.Message
	default:
		return rp.PushFrame(ctx, frame, dir)
	}

	msg, ok := decodeMessage(raw)
	if !ok || msg.Label != Label {
		return rp.PushFrame(ctx, frame, dir)
	}

	switch msg.Type {
	case "client-ready":
		if err := rp.PushFrame(ctx, frames.NewTransportMessageUrgentFrame(NewMessage("bot-ready", map[string]any{
			"version": "1.0.0",
		})), pipeline.Downstream); err != nil {
			return err
		}
		if rp.onClientReady != nil {
			return rp.onClientReady(ctx)
		}
		return nil
	case "send-text":
		if m, ok := msg.Data.(map[string]any); ok {
			if content, _ := m["content"].(string); content != "" {
				return rp.PushFrame(ctx, frames.NewTranscriptionFrame(content, "client", ""), pipeline.Downstream)
			}
		}
		return nil
	case "llm-function-call-result":
		if m, ok := msg.Data.(map[string]any); ok {
			fnName, _ := m["function_name"].(string)
			callID, _ := m["tool_call_id"].(string)
			args, _ := m["arguments"].(map[string]any)
			return rp.PushFrame(ctx, frames.NewFunctionCallResultFrame(fnName, callID, args, m["result"], true), pipeline.Downstream)
		}
		return nil
	case "disconnect-bot":
		return rp.PushFrame(ctx, frames.NewEndFrame(), pipeline.Downstream)
	default:
		return rp.PushFrame(ctx, frame, dir)
	}
}

func decodeMessage(raw any) (Message, bool) {
	switch v := raw.(type) {
	case Message:
		return v, true
	case *Message:
		if v == nil {
			return Message{}, false
		}
		return *v, true
	case []byte:
		var m Message
		if err := json.Unmarshal(v, &m); err == nil {
			return m, true
		}
	case string:
		var m Message
		if err := json.Unmarshal([]byte(v), &m); err == nil {
			return m, true
		}
	case map[string]any:
		b, err := json.Marshal(v)
		if err == nil {
			var m Message
			if json.Unmarshal(b, &m) == nil {
				return m, true
			}
		}
	}
	return Message{}, false
}

// Observer watches pipeline frames and converts key lifecycle/transcript/metric
// events into outgoing RTVI Messages delivered to send.
type Observer struct {
	mu   sync.Mutex
	seen map[uint64]struct{}
	send func(Message)
}

// NewObserver creates an RTVIObserver that invokes send for each outgoing RTVI event.
func NewObserver(send func(Message)) *Observer {
	return &Observer{
		seen: make(map[uint64]struct{}),
		send: send,
	}
}

// OnProcessFrame ignores processing events (RTVI emits on push).
func (o *Observer) OnProcessFrame(pipeline.FrameEvent) {}

// OnPushFrame translates pipeline frames into outgoing RTVI messages, deduplicated by frame ID.
func (o *Observer) OnPushFrame(ev pipeline.FrameEvent) {
	if ev.Frame == nil || o.send == nil {
		return
	}
	o.mu.Lock()
	if _, dup := o.seen[ev.Frame.ID()]; dup {
		o.mu.Unlock()
		return
	}
	o.seen[ev.Frame.ID()] = struct{}{}
	o.mu.Unlock()

	switch f := ev.Frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		o.send(NewMessage("user-started-speaking", nil))
	case *frames.UserStoppedSpeakingFrame:
		o.send(NewMessage("user-stopped-speaking", nil))
	case *frames.BotStartedSpeakingFrame:
		o.send(NewMessage("bot-started-speaking", nil))
	case *frames.BotStoppedSpeakingFrame:
		o.send(NewMessage("bot-stopped-speaking", nil))
	case *frames.TranscriptionFrame:
		o.send(NewMessage("user-transcription", map[string]any{
			"text":     f.Text,
			"user_id":  f.UserID,
			"final":    true,
			"language": f.Language,
		}))
	case *frames.InterimTranscriptionFrame:
		o.send(NewMessage("user-transcription", map[string]any{
			"text":     f.Text,
			"user_id":  f.UserID,
			"final":    false,
			"language": f.Language,
		}))
	case *frames.LLMFullResponseStartFrame:
		o.send(NewMessage("bot-llm-started", nil))
	case *frames.LLMTextFrame:
		o.send(NewMessage("bot-llm-text", map[string]any{"text": f.Text}))
	case *frames.LLMFullResponseEndFrame:
		o.send(NewMessage("bot-llm-stopped", nil))
	case *frames.TTSStartedFrame:
		o.send(NewMessage("bot-tts-started", nil))
	case *frames.TTSTextFrame:
		o.send(NewMessage("bot-tts-text", map[string]any{"text": f.Text}))
	case *frames.TTSStoppedFrame:
		o.send(NewMessage("bot-tts-stopped", nil))
	case *frames.FunctionCallInProgressFrame:
		o.send(NewMessage("llm-function-call", map[string]any{
			"function_name": f.FunctionName,
			"tool_call_id":  f.ToolCallID,
			"args":          f.Arguments,
		}))
	case *frames.InputAudioRawFrame:
		if len(f.Audio) >= 2 {
			o.send(NewMessage("user-audio-level", map[string]any{"value": pcm16RMSLevel(f.Audio)}))
		}
	case *frames.OutputAudioRawFrame:
		if len(f.Audio) >= 2 {
			o.send(NewMessage("bot-audio-level", map[string]any{"value": pcm16RMSLevel(f.Audio)}))
		}
	case *frames.MetricsFrame:
		o.send(NewMessage("metrics", f.Data))
	case *frames.ErrorFrame:
		o.send(NewMessage("error", map[string]any{
			"error": f.Message,
			"fatal": f.Fatal,
		}))
	}
}

func pcm16RMSLevel(pcm []byte) float64 {
	n := len(pcm) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := range n {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2 : i*2+2]))
		v := float64(s) / 32768.0
		sum += v * v
	}
	level := math.Sqrt(sum / float64(n))
	if level > 1.0 {
		return 1.0
	}
	return level
}
