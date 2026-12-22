package bus

import (
	"encoding/json"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	busv1 "github.com/greatacademy/pipego/libs/proto/gen/go/pipego/bus/v1"
)

// EncodeMessage serializes a bus Message into a Protobuf BusEnvelope binary payload.
// FramePayload messages are encoded using FrameWire; other payloads are JSON-encoded
// into the envelope's payload bytes.
func EncodeMessage(msg Message) ([]byte, error) {
	env := &busv1.BusEnvelope{
		Id:       proto.Uint64(msg.ID),
		Kind:     kindToProto(msg.Kind).Enum(),
		Priority: priorityToProto(msg.Priority).Enum(),
		Source:   proto.String(msg.Source),
		Target:   proto.String(msg.Target),
		JobId:    proto.String(msg.JobID),
		JobName:  proto.String(msg.JobName),
		Attempt:  proto.Int64(msg.Attempt),
	}
	if !msg.Timestamp.IsZero() {
		env.Timestamp = timestamppb.New(msg.Timestamp)
	}

	if msg.Payload != nil {
		switch p := msg.Payload.(type) {
		case FramePayload:
			fw, err := encodeFrameWire(p)
			if err != nil {
				return nil, fmt.Errorf("encode frame payload: %w", err)
			}
			env.Payload = fw
		case *FramePayload:
			if p != nil {
				fw, err := encodeFrameWire(*p)
				if err != nil {
					return nil, fmt.Errorf("encode frame payload: %w", err)
				}
				env.Payload = fw
			}
		default:
			raw, err := json.Marshal(p)
			if err != nil {
				return nil, fmt.Errorf("marshal bus payload: %w", err)
			}
			env.Payload = raw
		}
	}

	return proto.Marshal(env)
}

// DecodeMessage deserializes a Protobuf BusEnvelope binary payload back into a bus Message.
func DecodeMessage(data []byte) (Message, error) {
	var env busv1.BusEnvelope
	if err := proto.Unmarshal(data, &env); err != nil {
		return Message{}, fmt.Errorf("unmarshal bus envelope: %w", err)
	}
	msg := Message{
		ID:       env.GetId(),
		Kind:     protoToKind(env.GetKind()),
		Priority: protoToPriority(env.GetPriority()),
		Source:   env.GetSource(),
		Target:   env.GetTarget(),
		JobID:    env.GetJobId(),
		JobName:  env.GetJobName(),
		Attempt:  env.GetAttempt(),
	}
	if ts := env.GetTimestamp(); ts != nil {
		msg.Timestamp = ts.AsTime()
	}

	if len(env.GetPayload()) > 0 {
		if msg.Kind == KindFrame {
			fp, err := decodeFrameWire(env.GetPayload())
			if err != nil {
				return Message{}, fmt.Errorf("decode frame payload: %w", err)
			}
			msg.Payload = fp
		} else {
			var v any
			if err := json.Unmarshal(env.GetPayload(), &v); err != nil {
				return Message{}, fmt.Errorf("unmarshal bus payload: %w", err)
			}
			msg.Payload = v
			if msg.Kind == "" {
				if ui, ok := ExtractUIPayload(msg); ok && ui.UIKind != "" {
					msg.Kind = ui.UIKind
					msg.Payload = ui
				}
			}
		}
	}
	return msg, nil
}

func encodeFrameWire(fp FramePayload) ([]byte, error) {
	fw := &busv1.FrameWire{
		Upstream: proto.Bool(fp.Direction == pipeline.Upstream),
	}
	if fp.Frame == nil {
		return proto.Marshal(fw)
	}
	typeName, _, _ := strings.Cut(fp.Frame.Name(), "#")
	fw.Id = proto.Uint64(fp.Frame.ID())
	fw.Type = proto.String(typeName)
	fw.Interruptible = proto.Bool(fp.Frame.Interruptible())

	switch f := fp.Frame.(type) {
	case *frames.TextFrame:
		fw.Text = proto.String(f.Text)
	case *frames.LLMTextFrame:
		fw.Text = proto.String(f.Text)
	case *frames.TTSTextFrame:
		fw.Text = proto.String(f.Text)
	case *frames.TTSSpeakFrame:
		fw.Text = proto.String(f.Text)
	case *frames.TranscriptionFrame:
		fw.Text = proto.String(f.Text)
		if meta, err := json.Marshal(map[string]string{"user_id": f.UserID, "language": f.Language}); err == nil {
			fw.MetadataJson = meta
		}
	case *frames.InterimTranscriptionFrame:
		fw.Text = proto.String(f.Text)
		if meta, err := json.Marshal(map[string]string{"user_id": f.UserID, "language": f.Language}); err == nil {
			fw.MetadataJson = meta
		}
	case *frames.InputAudioRawFrame:
		fw.Audio = f.Audio
		fw.SampleRate = proto.Int32(int32(f.SampleRate))
		fw.NumChannels = proto.Int32(int32(f.NumChannels))
	case *frames.OutputAudioRawFrame:
		fw.Audio = f.Audio
		fw.SampleRate = proto.Int32(int32(f.SampleRate))
		fw.NumChannels = proto.Int32(int32(f.NumChannels))
	case *frames.TTSAudioRawFrame:
		fw.Audio = f.Audio
		fw.SampleRate = proto.Int32(int32(f.SampleRate))
		fw.NumChannels = proto.Int32(int32(f.NumChannels))
	}
	return proto.Marshal(fw)
}

func decodeFrameWire(data []byte) (FramePayload, error) {
	var fw busv1.FrameWire
	if err := proto.Unmarshal(data, &fw); err != nil {
		return FramePayload{}, err
	}
	dir := pipeline.Downstream
	if fw.GetUpstream() {
		dir = pipeline.Upstream
	}
	var f frames.Frame
	switch fw.GetType() {
	case "TextFrame":
		f = frames.NewTextFrame(fw.GetText())
	case "LLMTextFrame":
		f = frames.NewLLMTextFrame(fw.GetText())
	case "TTSTextFrame":
		f = frames.NewTTSTextFrame(fw.GetText())
	case "TTSSpeakFrame":
		f = frames.NewTTSSpeakFrame(fw.GetText())
	case "TranscriptionFrame":
		var meta map[string]string
		_ = json.Unmarshal(fw.GetMetadataJson(), &meta)
		f = frames.NewTranscriptionFrame(fw.GetText(), meta["user_id"], meta["language"])
	case "InterimTranscriptionFrame":
		var meta map[string]string
		_ = json.Unmarshal(fw.GetMetadataJson(), &meta)
		f = frames.NewInterimTranscriptionFrame(fw.GetText(), meta["user_id"], meta["language"])
	case "InputAudioRawFrame":
		f = frames.NewInputAudioRawFrame(fw.GetAudio(), int(fw.GetSampleRate()), int(fw.GetNumChannels()))
	case "OutputAudioRawFrame":
		f = frames.NewOutputAudioRawFrame(fw.GetAudio(), int(fw.GetSampleRate()), int(fw.GetNumChannels()))
	case "TTSAudioRawFrame":
		f = frames.NewTTSAudioRawFrame(fw.GetAudio(), int(fw.GetSampleRate()), int(fw.GetNumChannels()))
	case "InterruptionFrame":
		f = frames.NewInterruptionFrame()
	case "UserStartedSpeakingFrame":
		f = frames.NewUserStartedSpeakingFrame()
	case "UserStoppedSpeakingFrame":
		f = frames.NewUserStoppedSpeakingFrame()
	case "EndFrame":
		f = frames.NewEndFrame()
	default:
		f = frames.NewTextFrame(fw.GetText())
	}
	return FramePayload{Frame: f, Direction: dir}, nil
}

func kindToProto(k Kind) busv1.MessageKind {
	switch k {
	case KindFrame:
		return busv1.MessageKind_MESSAGE_KIND_FRAME
	case KindWorkerReady:
		return busv1.MessageKind_MESSAGE_KIND_WORKER_READY
	case KindWorkerStopped:
		return busv1.MessageKind_MESSAGE_KIND_WORKER_STOPPED
	case KindJobRequest:
		return busv1.MessageKind_MESSAGE_KIND_JOB_REQUEST
	case KindJobUpdate:
		return busv1.MessageKind_MESSAGE_KIND_JOB_UPDATE
	case KindJobResult:
		return busv1.MessageKind_MESSAGE_KIND_JOB_RESULT
	case KindJobCancel:
		return busv1.MessageKind_MESSAGE_KIND_JOB_CANCEL
	case KindUIEvent, KindUIStateUpdate, KindUIAction, KindUIToast:
		return busv1.MessageKind_MESSAGE_KIND_UNSPECIFIED
	default:
		return busv1.MessageKind_MESSAGE_KIND_UNSPECIFIED
	}
}

func protoToKind(k busv1.MessageKind) Kind {
	switch k {
	case busv1.MessageKind_MESSAGE_KIND_FRAME:
		return KindFrame
	case busv1.MessageKind_MESSAGE_KIND_WORKER_READY:
		return KindWorkerReady
	case busv1.MessageKind_MESSAGE_KIND_WORKER_STOPPED:
		return KindWorkerStopped
	case busv1.MessageKind_MESSAGE_KIND_JOB_REQUEST:
		return KindJobRequest
	case busv1.MessageKind_MESSAGE_KIND_JOB_UPDATE:
		return KindJobUpdate
	case busv1.MessageKind_MESSAGE_KIND_JOB_RESULT:
		return KindJobResult
	case busv1.MessageKind_MESSAGE_KIND_JOB_CANCEL:
		return KindJobCancel
	case busv1.MessageKind_MESSAGE_KIND_UNSPECIFIED:
		return ""
	default:
		return ""
	}
}

func priorityToProto(p Priority) busv1.MessagePriority {
	switch p {
	case PrioritySystem:
		return busv1.MessagePriority_MESSAGE_PRIORITY_SYSTEM
	case PriorityNormal:
		return busv1.MessagePriority_MESSAGE_PRIORITY_NORMAL
	default:
		return busv1.MessagePriority_MESSAGE_PRIORITY_UNSPECIFIED
	}
}

func protoToPriority(p busv1.MessagePriority) Priority {
	switch p {
	case busv1.MessagePriority_MESSAGE_PRIORITY_SYSTEM:
		return PrioritySystem
	case busv1.MessagePriority_MESSAGE_PRIORITY_NORMAL,
		busv1.MessagePriority_MESSAGE_PRIORITY_UNSPECIFIED:
		return PriorityNormal
	default:
		return PriorityNormal
	}
}
