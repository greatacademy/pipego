package livekit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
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
	Codec                     audio.AudioCodec
	AudioFilter               audio.AudioFilter
	Mixer                     *audio.LoopMixer
	EnableVideo               bool
	VideoMIMEType             string
	ChunkDuration             time.Duration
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

// Transport bridges a LiveKit Room (wideband Opus/G.722/G.711 audio, video tracks,
// and DataPackets) to PipeGo Input and paced BaseOutputTransport processors.
type Transport struct {
	cfg Config

	mu         sync.Mutex
	room       *lksdk.Room
	codec      audio.AudioCodec
	ownsCodec  bool
	audioTrack *lksdk.LocalSampleTrack
	videoTrack *lksdk.LocalSampleTrack

	input  *inputProcessor
	output *pipeline.BaseOutputTransport
}

// NewTransport constructs a LiveKit Transport with wideband audio (48kHz Opus or
// 16kHz G.722 by default), 20ms playback pacing, and atomic InterruptionFrame flushing.
func NewTransport(cfg Config) *Transport {
	if cfg.InputSampleRate <= 0 {
		cfg.InputSampleRate = 16000
	}
	if cfg.Resampler == nil {
		cfg.Resampler = audio.LinearResampler{}
	}
	if cfg.ChunkDuration <= 0 {
		cfg.ChunkDuration = 20 * time.Millisecond
	}
	codec := cfg.Codec
	ownsCodec := false
	if codec == nil {
		codec = audio.PreferredWidebandCodec()
		ownsCodec = true
	}

	t := &Transport{
		cfg:       cfg,
		codec:     codec,
		ownsCodec: ownsCodec,
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("LiveKitInput", t.input.handleFrame)

	var mixFn func([]byte) []byte
	if cfg.Mixer != nil {
		mixFn = cfg.Mixer.Mix
	}
	t.output = pipeline.NewBaseOutputTransport("LiveKitOutput", pipeline.OutputTransportConfig{
		SampleRate:    codec.SampleRate(),
		NumChannels:   codec.Channels(),
		ChunkDuration: cfg.ChunkDuration,
		Resample:      cfg.Resampler.Resample,
		Mixer:         mixFn,
		WriteAudio:    t.writeAudioSample,
		WriteVideo:    t.writeVideoFrame,
		WriteMessage: func(_ context.Context, msg any, _ bool) error {
			return t.publishData(msg)
		},
		OnEnd: func(_ context.Context) error {
			t.Disconnect()
			return nil
		},
	})
	return t
}

// Input returns the pipeline processor receiving audio, video, and data from the LiveKit room.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the paced BaseOutputTransport processor publishing audio, video, and data.
func (t *Transport) Output() *pipeline.BaseOutputTransport { return t.output }

// Codec returns the active outbound audio codec.
func (t *Transport) Codec() audio.AudioCodec { return t.codec }

// Connect joins the LiveKit room and publishes local wideband audio (and optional video) tracks.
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
				switch track.Kind() {
				case webrtc.RTPCodecTypeAudio:
					t.input.Go(func() { t.readAudioTrack(track) })
				case webrtc.RTPCodecTypeVideo:
					t.input.Go(func() { t.readVideoTrack(track) })
				case webrtc.RTPCodecTypeUnknown:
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

	sdpChannels := uint16(t.codec.Channels())
	if strings.EqualFold(t.codec.MIMEType(), webrtc.MimeTypeOpus) {
		sdpChannels = 2
	}
	audioTrack, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  t.codec.MIMEType(),
		ClockRate: uint32(t.codec.RTPClockRate()),
		Channels:  sdpChannels,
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

	var videoTrack *lksdk.LocalSampleTrack
	if t.cfg.EnableVideo {
		vMime := t.cfg.VideoMIMEType
		if vMime == "" {
			vMime = webrtc.MimeTypeVP8
		}
		videoTrack, err = lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
			MimeType:  vMime,
			ClockRate: 90000,
		})
		if err != nil {
			room.Disconnect()
			return fmt.Errorf("create livekit video track: %w", err)
		}
		if _, err := room.LocalParticipant.PublishTrack(videoTrack, &lksdk.TrackPublicationOptions{
			Name: "pipego-video",
		}); err != nil {
			room.Disconnect()
			return fmt.Errorf("publish livekit video track: %w", err)
		}
	}

	t.mu.Lock()
	t.room = room
	t.audioTrack = audioTrack
	t.videoTrack = videoTrack
	t.mu.Unlock()
	return nil
}

// Disconnect leaves the LiveKit room and releases owned codec resources.
func (t *Transport) Disconnect() {
	t.mu.Lock()
	room := t.room
	t.room = nil
	t.audioTrack = nil
	t.videoTrack = nil
	owns := t.ownsCodec
	codec := t.codec
	t.ownsCodec = false
	t.mu.Unlock()
	if room != nil {
		room.Disconnect()
	}
	if owns && codec != nil {
		_ = codec.Close()
	}
}

func resolveRemoteCodec(mime string, fallback audio.AudioCodec) (audio.AudioCodec, bool) {
	switch strings.ToLower(mime) {
	case strings.ToLower(webrtc.MimeTypeOpus):
		if strings.EqualFold(fallback.MIMEType(), webrtc.MimeTypeOpus) {
			return fallback, false
		}
		if c, err := audio.NewOpusCodec(1); err == nil {
			return c, true
		}
	case strings.ToLower(webrtc.MimeTypeG722):
		if strings.EqualFold(fallback.MIMEType(), webrtc.MimeTypeG722) {
			return fallback, false
		}
		return audio.NewG722Codec(), true
	case strings.ToLower(webrtc.MimeTypePCMA):
		return audio.PCMACodec{}, false
	case strings.ToLower(webrtc.MimeTypePCMU):
		return audio.PCMUCodec{}, false
	}
	return fallback, false
}

func (t *Transport) readAudioTrack(remote *webrtc.TrackRemote) {
	decCodec, ownsDec := resolveRemoteCodec(remote.Codec().MimeType, t.codec)
	if ownsDec {
		defer func() { _ = decCodec.Close() }()
	}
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
		rawPCM, err := decCodec.Decode(pkt.Payload)
		if err != nil || len(rawPCM) == 0 {
			continue
		}
		pcm, err := t.cfg.Resampler.Resample(rawPCM, decCodec.SampleRate(), t.cfg.InputSampleRate)
		if err != nil {
			continue
		}
		if t.cfg.AudioFilter != nil {
			if filtered, ferr := t.cfg.AudioFilter.Filter(context.Background(), pcm, t.cfg.InputSampleRate); ferr == nil {
				pcm = filtered
			}
		}
		_ = t.input.PushFrame(context.Background(), frames.NewInputAudioRawFrame(pcm, t.cfg.InputSampleRate, 1), pipeline.Downstream)
	}
}

func (t *Transport) readVideoTrack(remote *webrtc.TrackRemote) {
	format := strings.ToLower(strings.TrimPrefix(remote.Codec().MimeType, "video/"))
	var frameBuf []byte
	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			return
		}
		if len(pkt.Payload) == 0 {
			continue
		}
		frameBuf = append(frameBuf, pkt.Payload...)
		if pkt.Marker {
			cp := make([]byte, len(frameBuf))
			copy(cp, frameBuf)
			frameBuf = frameBuf[:0]
			_ = t.input.PushFrame(context.Background(), frames.NewInputImageRawFrame(cp, 0, 0, format), pipeline.Downstream)
		}
	}
}

func (t *Transport) writeAudioSample(_ context.Context, pcm []byte, sampleRate, _ int) error {
	t.mu.Lock()
	track := t.audioTrack
	t.mu.Unlock()
	if len(pcm) == 0 || track == nil {
		return nil
	}
	targetRate := t.codec.SampleRate()
	if sampleRate > 0 && sampleRate != targetRate {
		var err error
		pcm, err = t.cfg.Resampler.Resample(pcm, sampleRate, targetRate)
		if err != nil {
			return err
		}
	}
	encoded, err := t.codec.Encode(pcm)
	if err != nil || len(encoded) == 0 {
		return err
	}
	samples := len(pcm) / (2 * max(1, t.codec.Channels()))
	dur := time.Duration(samples) * time.Second / time.Duration(targetRate)
	if dur <= 0 {
		dur = t.cfg.ChunkDuration
	}
	return track.WriteSample(media.Sample{Data: encoded, Duration: dur}, nil)
}

func (t *Transport) writeVideoFrame(_ context.Context, img *frames.OutputImageRawFrame) error {
	t.mu.Lock()
	track := t.videoTrack
	t.mu.Unlock()
	if img == nil || len(img.Image) == 0 || track == nil {
		return nil
	}
	return track.WriteSample(media.Sample{Data: img.Image, Duration: 33 * time.Millisecond}, nil)
}

func (t *Transport) publishData(msg any) error {
	t.mu.Lock()
	room := t.room
	t.mu.Unlock()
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

type inputProcessor struct {
	*pipeline.BaseProcessor
	transport *Transport
}

func (in *inputProcessor) Start(ctx context.Context) error {
	if in.transport.cfg.AudioFilter != nil {
		if err := in.transport.cfg.AudioFilter.Start(ctx, in.transport.cfg.InputSampleRate); err != nil {
			return err
		}
	}
	return in.BaseProcessor.Start(ctx)
}

func (in *inputProcessor) Stop(ctx context.Context) error {
	if in.transport.cfg.AudioFilter != nil {
		_ = in.transport.cfg.AudioFilter.Stop(ctx)
	}
	return in.BaseProcessor.Stop(ctx)
}

func (in *inputProcessor) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	return in.PushFrame(ctx, frame, dir)
}
