package livekit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/livekit/protocol/auth"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Config configures a LiveKit Room Transport.
type Config struct {
	URL                       string
	APIKey                    string
	APISecret                 string
	RoomName                  string
	Identity                  string
	Token                     string
	InputSampleRate           int
	Resampler                 audio.Resampler
	OnParticipantConnected    func(identity string)
	OnParticipantDisconnected func(identity string)
}

// GenerateToken mints a LiveKit JWT access token for joining roomName as identity.
func GenerateToken(apiKey, apiSecret, roomName, identity string, ttl time.Duration) (string, error) {
	if apiKey == "" || apiSecret == "" {
		return "", errors.New("livekit apiKey and apiSecret are required")
	}
	if ttl <= 0 {
		ttl = time.Hour
	}
	at := auth.NewAccessToken(apiKey, apiSecret)
	grant := &auth.VideoGrant{
		RoomJoin: true,
		Room:     roomName,
	}
	at.SetVideoGrant(grant).SetIdentity(identity).SetValidFor(ttl)
	return at.ToJWT()
}

// Transport bridges a LiveKit Room (audio tracks + DataPackets) to PipeGo
// Input and Output pipeline processors.
type Transport struct {
	cfg Config

	mu         sync.Mutex
	room       *lksdk.Room
	audioTrack *lksdk.LocalSampleTrack

	input  *inputProcessor
	output *outputProcessor
}

// NewTransport constructs a LiveKit Transport. Call Connect (or Start the Input
// processor) to join the configured room.
func NewTransport(cfg Config) *Transport {
	if cfg.InputSampleRate <= 0 {
		cfg.InputSampleRate = 16000
	}
	if cfg.Resampler == nil {
		cfg.Resampler = audio.LinearResampler{}
	}
	t := &Transport{cfg: cfg}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("LiveKitInput", t.input.handleFrame)
	t.output = &outputProcessor{transport: t}
	t.output.BaseProcessor = pipeline.NewBaseProcessor("LiveKitOutput", t.output.handleFrame)
	return t
}

// Input returns the pipeline processor receiving audio and data from the LiveKit room.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the pipeline processor publishing audio and data to the LiveKit room.
func (t *Transport) Output() pipeline.Processor { return t.output }

// Connect joins the LiveKit room and publishes a local PCMU audio track.
func (t *Transport) Connect(_ context.Context) error {
	cb := &lksdk.RoomCallback{
		OnParticipantConnected: func(p *lksdk.RemoteParticipant) {
			if t.cfg.OnParticipantConnected != nil && p != nil {
				t.cfg.OnParticipantConnected(p.Identity())
			}
		},
		OnParticipantDisconnected: func(p *lksdk.RemoteParticipant) {
			if t.cfg.OnParticipantDisconnected != nil && p != nil {
				t.cfg.OnParticipantDisconnected(p.Identity())
			}
		},
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, _ *lksdk.RemoteParticipant) {
				if track.Kind() == webrtc.RTPCodecTypeAudio {
					t.input.Go(func() { t.readAudioTrack(track) })
				}
			},
			OnDataPacket: func(data lksdk.DataPacket, _ lksdk.DataReceiveParams) {
				if userPkt, ok := data.(*lksdk.UserDataPacket); ok {
					cp := make([]byte, len(userPkt.Payload))
					copy(cp, userPkt.Payload)
					_ = t.input.PushFrame(context.Background(), frames.NewTransportMessageFrame(cp), pipeline.Downstream)
				}
			},
		},
	}

	var (
		room *lksdk.Room
		err  error
	)
	if t.cfg.Token != "" {
		room, err = lksdk.ConnectToRoomWithToken(t.cfg.URL, t.cfg.Token, cb)
	} else {
		room, err = lksdk.ConnectToRoom(t.cfg.URL, lksdk.ConnectInfo{
			APIKey:              t.cfg.APIKey,
			APISecret:           t.cfg.APISecret,
			RoomName:            t.cfg.RoomName,
			ParticipantIdentity: t.cfg.Identity,
		}, cb)
	}
	if err != nil {
		return fmt.Errorf("connect livekit room: %w", err)
	}

	audioTrack, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypePCMU,
		ClockRate: 8000,
		Channels:  1,
	})
	if err != nil {
		room.Disconnect()
		return fmt.Errorf("create livekit audio track: %w", err)
	}
	if _, err := room.LocalParticipant.PublishTrack(audioTrack, &lksdk.TrackPublicationOptions{
		Name: "pipego-audio",
	}); err != nil {
		room.Disconnect()
		return fmt.Errorf("publish livekit audio track: %w", err)
	}

	t.mu.Lock()
	t.room = room
	t.audioTrack = audioTrack
	t.mu.Unlock()
	return nil
}

// Disconnect leaves the LiveKit room.
func (t *Transport) Disconnect() {
	t.mu.Lock()
	room := t.room
	t.room = nil
	t.audioTrack = nil
	t.mu.Unlock()
	if room != nil {
		room.Disconnect()
	}
}

func (t *Transport) readAudioTrack(remote *webrtc.TrackRemote) {
	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				_ = t.input.PushError(context.Background(), "livekit read RTP failed", err, false)
			}
			return
		}
		if len(pkt.Payload) == 0 {
			continue
		}
		pcm8k := audio.DecodeULaw(pkt.Payload)
		pcm, err := t.cfg.Resampler.Resample(pcm8k, 8000, t.cfg.InputSampleRate)
		if err != nil {
			continue
		}
		_ = t.input.PushFrame(context.Background(), frames.NewInputAudioRawFrame(pcm, t.cfg.InputSampleRate, 1), pipeline.Downstream)
	}
}

type inputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
}

func (in *inputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return in.PushFrame(ctx, frame, dir)
}

type outputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
}

func (out *outputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir == pipeline.Downstream {
		switch f := frame.(type) {
		case *frames.OutputAudioRawFrame:
			if err := out.writeAudio(f.Audio, f.SampleRate); err != nil {
				return err
			}
		case *frames.TTSAudioRawFrame:
			if err := out.writeAudio(f.Audio, f.SampleRate); err != nil {
				return err
			}
		case *frames.TransportMessageFrame:
			if err := out.publishData(f.Message); err != nil {
				return err
			}
		case *frames.TransportMessageUrgentFrame:
			if err := out.publishData(f.Message); err != nil {
				return err
			}
		case *frames.EndFrame:
			out.transport.Disconnect()
		}
	}
	return out.PushFrame(ctx, frame, dir)
}

func (out *outputProcessor) writeAudio(pcm []byte, sampleRate int) error {
	out.transport.mu.Lock()
	track := out.transport.audioTrack
	out.transport.mu.Unlock()
	if len(pcm) == 0 || track == nil {
		return nil
	}
	pcm8k, err := out.transport.cfg.Resampler.Resample(pcm, sampleRate, 8000)
	if err != nil {
		return err
	}
	ulaw := audio.EncodeULaw(pcm8k)
	dur := time.Duration(len(ulaw)) * time.Second / 8000
	if dur <= 0 {
		dur = 20 * time.Millisecond
	}
	return track.WriteSample(media.Sample{Data: ulaw, Duration: dur}, nil)
}

func (out *outputProcessor) publishData(msg any) error {
	out.transport.mu.Lock()
	room := out.transport.room
	out.transport.mu.Unlock()
	if room == nil {
		return nil
	}
	var payload []byte
	switch v := msg.(type) {
	case []byte:
		payload = v
	case string:
		payload = []byte(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		payload = b
	}
	return room.LocalParticipant.PublishDataPacket(&lksdk.UserDataPacket{
		Payload: payload,
	})
}
