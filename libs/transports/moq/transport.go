package moq

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// TrackKind identifies the MoQ track media type within a track namespace.
type TrackKind uint8

const (
	// TrackAudio carries encoded or raw PCM16 audio objects.
	TrackAudio TrackKind = 1
	// TrackVideo carries raw or compressed video key/delta objects.
	TrackVideo TrackKind = 2
	// TrackControl carries JSON control / app-message objects.
	TrackControl TrackKind = 3
)

// ObjectHeader represents an IETF MoQ Transport object header (namespace, track, group, object, kind).
type ObjectHeader struct {
	Namespace string
	TrackName string
	Kind      TrackKind
	GroupID   uint64
	ObjectID  uint64
	Meta      uint32 // sampleRate for audio, packed (width<<16 | height) for video
}

// EncodeObject serializes an MoQ ObjectHeader and payload onto w using length-prefixed wire framing.
func EncodeObject(w io.Writer, hdr ObjectHeader, payload []byte) error {
	ns := []byte(hdr.Namespace)
	tn := []byte(hdr.TrackName)
	if len(ns) > 255 || len(tn) > 255 {
		return errors.New("moq namespace or track name exceeds 255 bytes")
	}
	var fixed [1 + 1 + 1 + 8 + 8 + 4 + 4]byte
	fixed[0] = byte(len(ns))
	fixed[1] = byte(len(tn))
	fixed[2] = byte(hdr.Kind)
	binary.BigEndian.PutUint64(fixed[3:11], hdr.GroupID)
	binary.BigEndian.PutUint64(fixed[11:19], hdr.ObjectID)
	binary.BigEndian.PutUint32(fixed[19:23], hdr.Meta)
	binary.BigEndian.PutUint32(fixed[23:27], uint32(len(payload)))

	if _, err := w.Write(fixed[:]); err != nil {
		return fmt.Errorf("write moq fixed header: %w", err)
	}
	if _, err := w.Write(ns); err != nil {
		return fmt.Errorf("write moq namespace: %w", err)
	}
	if _, err := w.Write(tn); err != nil {
		return fmt.Errorf("write moq track name: %w", err)
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return fmt.Errorf("write moq payload: %w", err)
		}
	}
	return nil
}

// DecodeObject reads one MoQ ObjectHeader and payload from r.
func DecodeObject(r io.Reader) (ObjectHeader, []byte, error) {
	var fixed [27]byte
	if _, err := io.ReadFull(r, fixed[:]); err != nil {
		return ObjectHeader{}, nil, err
	}
	nsLen := int(fixed[0])
	tnLen := int(fixed[1])
	hdr := ObjectHeader{
		Kind:     TrackKind(fixed[2]),
		GroupID:  binary.BigEndian.Uint64(fixed[3:11]),
		ObjectID: binary.BigEndian.Uint64(fixed[11:19]),
		Meta:     binary.BigEndian.Uint32(fixed[19:23]),
	}
	payloadLen := binary.BigEndian.Uint32(fixed[23:27])
	if payloadLen > 16*1024*1024 {
		return ObjectHeader{}, nil, fmt.Errorf("moq object payload %d exceeds 16MiB limit", payloadLen)
	}
	names := make([]byte, nsLen+tnLen)
	if _, err := io.ReadFull(r, names); err != nil {
		return ObjectHeader{}, nil, err
	}
	hdr.Namespace = string(names[:nsLen])
	hdr.TrackName = string(names[nsLen:])

	payload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return ObjectHeader{}, nil, err
		}
	}
	return hdr, payload, nil
}

// Config configures a Media over QUIC (MoQ) pipeline transport over any QUIC/WebTransport stream pair.
type Config struct {
	Namespace  string
	AudioTrack string
	VideoTrack string
	DataTrack  string
	SampleRate int
	Codec      audio.AudioCodec
}

// Transport bridges MoQ object streams (io.ReadWriteCloser / QUIC bidirectional or unidirectional streams)
// into Pipego Input() and paced Output() processors.
type Transport struct {
	cfg    Config
	inProc *pipeline.BaseProcessor
	outTr  *pipeline.BaseOutputTransport

	writeMu sync.Mutex
	writer  io.Writer
	groupID atomic.Uint64
	objID   atomic.Uint64
}

// NewTransport constructs an MoQ Transport using rw for outbound objects (and ServeReader for inbound objects).
func NewTransport(cfg Config, writer io.Writer) *Transport {
	if cfg.Namespace == "" {
		cfg.Namespace = "pipego/session"
	}
	if cfg.AudioTrack == "" {
		cfg.AudioTrack = "audio0"
	}
	if cfg.VideoTrack == "" {
		cfg.VideoTrack = "video0"
	}
	if cfg.DataTrack == "" {
		cfg.DataTrack = "control0"
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 48000
		if cfg.Codec != nil {
			cfg.SampleRate = cfg.Codec.SampleRate()
		}
	}
	t := &Transport{cfg: cfg, writer: writer}
	t.groupID.Store(1)

	t.inProc = pipeline.NewBaseProcessor("MoQInput", func(ctx context.Context, f frames.Frame, dir pipeline.Direction) error {
		return t.inProc.PushFrame(ctx, f, dir)
	})
	t.outTr = pipeline.NewBaseOutputTransport("MoQOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.SampleRate,
		NumChannels:   1,
		ChunkDuration: 20 * time.Millisecond,
		WriteAudio:    t.writeAudioObject,
		WriteVideo:    t.writeVideoObject,
		WriteMessage:  t.writeControlObject,
	})
	return t
}

// Input returns the MoQ input processor.
func (t *Transport) Input() pipeline.Processor { return t.inProc }

// Output returns the paced MoQ output processor.
func (t *Transport) Output() *pipeline.BaseOutputTransport { return t.outTr }

// NextGroup advances the MoQ GroupID (e.g. on a new utterance or video GOP keyframe) and resets ObjectID.
func (t *Transport) NextGroup() uint64 {
	t.objID.Store(0)
	return t.groupID.Add(1)
}

// ServeReader reads MoQ objects from r until EOF or ctx cancellation and pushes frames downstream.
func (t *Transport) ServeReader(ctx context.Context, r io.Reader) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, payload, err := DecodeObject(r)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch hdr.Kind {
		case TrackAudio:
			pcm := payload
			sr := int(hdr.Meta)
			if t.cfg.Codec != nil {
				pcm, err = t.cfg.Codec.Decode(payload)
				if err != nil {
					continue
				}
				sr = t.cfg.Codec.SampleRate()
			}
			if sr <= 0 {
				sr = t.cfg.SampleRate
			}
			_ = t.inProc.PushFrame(ctx, frames.NewInputAudioRawFrame(pcm, sr, 1), pipeline.Downstream)
		case TrackVideo:
			w := int(hdr.Meta >> 16)
			h := int(hdr.Meta & 0xFFFF)
			_ = t.inProc.PushFrame(ctx, frames.NewInputImageRawFrame(payload, w, h, "raw"), pipeline.Downstream)
		case TrackControl:
			var msg any
			if json.Unmarshal(payload, &msg) == nil {
				_ = t.inProc.PushFrame(ctx, frames.NewTransportMessageFrame(msg), pipeline.Downstream)
			}
		default:
		}
	}
}

func (t *Transport) emit(hdr ObjectHeader, payload []byte) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if t.writer == nil {
		return nil
	}
	hdr.Namespace = t.cfg.Namespace
	hdr.GroupID = t.groupID.Load()
	hdr.ObjectID = t.objID.Add(1)
	return EncodeObject(t.writer, hdr, payload)
}

func (t *Transport) writeAudioObject(_ context.Context, pcm []byte, sampleRate, _ int) error {
	payload := pcm
	if t.cfg.Codec != nil {
		var err error
		payload, err = t.cfg.Codec.Encode(pcm)
		if err != nil {
			return err
		}
	}
	return t.emit(ObjectHeader{
		TrackName: t.cfg.AudioTrack,
		Kind:      TrackAudio,
		Meta:      uint32(sampleRate),
	}, payload)
}

func (t *Transport) writeVideoObject(_ context.Context, img *frames.OutputImageRawFrame) error {
	if img == nil {
		return nil
	}
	meta := (uint32(img.Width&0xFFFF) << 16) | uint32(img.Height&0xFFFF)
	return t.emit(ObjectHeader{
		TrackName: t.cfg.VideoTrack,
		Kind:      TrackVideo,
		Meta:      meta,
	}, img.Image)
}

func (t *Transport) writeControlObject(_ context.Context, payload any, _ bool) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return t.emit(ObjectHeader{
		TrackName: t.cfg.DataTrack,
		Kind:      TrackControl,
	}, raw)
}
