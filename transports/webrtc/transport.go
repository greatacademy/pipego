package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/greatacademy/pipego/audio"
	"github.com/greatacademy/pipego/frames"
	"github.com/greatacademy/pipego/pipeline"
)

// Config configures a Pion WebRTC Transport.
type Config struct {
	ICEServers              []webrtc.ICEServer
	SettingEngine           *webrtc.SettingEngine
	InputSampleRate         int
	Resampler               audio.Resampler
	Codec                   audio.AudioCodec
	AudioFilter             audio.AudioFilter
	Mixer                   *audio.LoopMixer
	EnableVideo             bool
	VideoMIMEType           string
	ChunkDuration           time.Duration
	OnConnectionStateChange func(webrtc.PeerConnectionState)
	// OnTrackStatus fires when a @pipecat-ai/small-webrtc-transport client sends
	// an in-band DataChannel signalling trackStatus mute/unmute message.
	OnTrackStatus func(receiverIndex int, enabled bool)
}

// Transport bridges a Pion WebRTC PeerConnection (wideband Opus/G.722/G.711 audio,
// VP8/H.264 video tracks, and RTVI DataChannel) to Pipego Input and paced Output processors.
type Transport struct {
	cfg Config

	mu         sync.Mutex
	pc         *webrtc.PeerConnection
	codec      audio.AudioCodec
	ownsCodec  bool
	audioTrack *webrtc.TrackLocalStaticSample
	videoTrack *webrtc.TrackLocalStaticSample
	dc         *webrtc.DataChannel

	input  *inputProcessor
	output *pipeline.BaseOutputTransport
}

// NewTransport creates a Pion WebRTC Transport with wideband Opus (48kHz) or G.722 (16kHz)
// audio by default, paced 20ms playback, and atomic InterruptionFrame flushing.
func NewTransport(cfg Config) (*Transport, error) {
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

	me := &webrtc.MediaEngine{}
	if err := me.RegisterDefaultCodecs(); err != nil {
		if ownsCodec {
			_ = codec.Close()
		}
		return nil, fmt.Errorf("register default codecs: %w", err)
	}
	apiOpts := []func(*webrtc.API){webrtc.WithMediaEngine(me)}
	if cfg.SettingEngine != nil {
		apiOpts = append(apiOpts, webrtc.WithSettingEngine(*cfg.SettingEngine))
	}
	api := webrtc.NewAPI(apiOpts...)

	pc, err := api.NewPeerConnection(webrtc.Configuration{
		ICEServers: cfg.ICEServers,
	})
	if err != nil {
		if ownsCodec {
			_ = codec.Close()
		}
		return nil, fmt.Errorf("new peer connection: %w", err)
	}

	sdpChannels := uint16(codec.Channels())
	if strings.EqualFold(codec.MIMEType(), webrtc.MimeTypeOpus) {
		// RFC 7587 §7 mandates opus/48000/2 in WebRTC SDP even for mono voice streams.
		sdpChannels = 2
	}
	audioTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{
			MimeType:  codec.MIMEType(),
			ClockRate: uint32(codec.RTPClockRate()),
			Channels:  sdpChannels,
		},
		"audio",
		"pipego",
	)
	if err != nil {
		_ = pc.Close()
		if ownsCodec {
			_ = codec.Close()
		}
		return nil, fmt.Errorf("new audio track: %w", err)
	}
	if _, err := pc.AddTrack(audioTrack); err != nil {
		_ = pc.Close()
		if ownsCodec {
			_ = codec.Close()
		}
		return nil, fmt.Errorf("add audio track: %w", err)
	}

	var videoTrack *webrtc.TrackLocalStaticSample
	if cfg.EnableVideo {
		vMime := cfg.VideoMIMEType
		if vMime == "" {
			vMime = webrtc.MimeTypeVP8
		}
		videoTrack, err = webrtc.NewTrackLocalStaticSample(
			webrtc.RTPCodecCapability{MimeType: vMime, ClockRate: 90000},
			"video",
			"pipego",
		)
		if err != nil {
			_ = pc.Close()
			if ownsCodec {
				_ = codec.Close()
			}
			return nil, fmt.Errorf("new video track: %w", err)
		}
		if _, err := pc.AddTrack(videoTrack); err != nil {
			_ = pc.Close()
			if ownsCodec {
				_ = codec.Close()
			}
			return nil, fmt.Errorf("add video track: %w", err)
		}
	}

	t := &Transport{
		cfg:        cfg,
		pc:         pc,
		codec:      codec,
		ownsCodec:  ownsCodec,
		audioTrack: audioTrack,
		videoTrack: videoTrack,
	}
	if cfg.OnConnectionStateChange != nil {
		pc.OnConnectionStateChange(cfg.OnConnectionStateChange)
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("WebRTCInput", t.input.handleFrame)

	var mixFn func([]byte) []byte
	if cfg.Mixer != nil {
		mixFn = cfg.Mixer.Mix
	}

	t.output = pipeline.NewBaseOutputTransport("WebRTCOutput", pipeline.OutputTransportConfig{
		SampleRate:    codec.SampleRate(),
		NumChannels:   codec.Channels(),
		ChunkDuration: cfg.ChunkDuration,
		Resample:      cfg.Resampler.Resample,
		Mixer:         mixFn,
		WriteAudio:    t.writeAudioSample,
		WriteVideo:    t.writeVideoFrame,
		WriteMessage: func(_ context.Context, msg any, _ bool) error {
			return t.writeDataChannel(msg)
		},
		OnEnd: func(_ context.Context) error {
			return t.Close()
		},
	})

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		t.attachDataChannel(dc)
	})
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		switch remote.Kind() {
		case webrtc.RTPCodecTypeAudio:
			t.input.Go(func() { t.readAudioTrack(remote) })
		case webrtc.RTPCodecTypeVideo:
			t.input.Go(func() { t.readVideoTrack(remote) })
		case webrtc.RTPCodecTypeUnknown:
		}
	})

	return t, nil
}

// Input returns the pipeline processor receiving frames from the WebRTC peer.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the paced BaseOutputTransport processor sending frames to the WebRTC peer.
func (t *Transport) Output() *pipeline.BaseOutputTransport { return t.output }

// Codec returns the active outbound audio codec.
func (t *Transport) Codec() audio.AudioCodec { return t.codec }

// PeerConnection returns the underlying Pion PeerConnection.
func (t *Transport) PeerConnection() *webrtc.PeerConnection { return t.pc }

// AddICECandidate adds a Trickle ICE candidate received from the remote peer.
func (t *Transport) AddICECandidate(cand webrtc.ICECandidateInit) error {
	t.mu.Lock()
	pc := t.pc
	t.mu.Unlock()
	if pc == nil {
		return errors.New("peer connection closed")
	}
	return pc.AddICECandidate(cand)
}

// SendRenegotiate sends a SmallWebRTC in-band DataChannel signalling message
// asking the browser client to renegotiate its RTCPeerConnection.
func (t *Transport) SendRenegotiate() error {
	return t.writeDataChannel(map[string]any{
		"type":    "signalling",
		"message": map[string]any{"type": "renegotiate"},
	})
}

// SendPeerLeft notifies the browser client over DataChannel that the server peer
// is leaving cleanly before closing the PeerConnection.
func (t *Transport) SendPeerLeft() error {
	return t.writeDataChannel(map[string]any{
		"type":    "signalling",
		"message": map[string]any{"type": "peerLeft"},
	})
}

// Close notifies the peer via DataChannel (peerLeft) and closes the underlying
// PeerConnection and owned codec resources.
func (t *Transport) Close() error {
	_ = t.SendPeerLeft()
	t.mu.Lock()
	pc := t.pc
	t.pc = nil
	owns := t.ownsCodec
	codec := t.codec
	t.ownsCodec = false
	t.mu.Unlock()
	var err error
	if pc != nil {
		err = pc.Close()
	}
	if owns && codec != nil {
		_ = codec.Close()
	}
	return err
}

// HandleOffer processes an SDP offer and returns the local SDP answer once ICE gathering completes.
func (t *Transport) HandleOffer(ctx context.Context, offer webrtc.SessionDescription) (webrtc.SessionDescription, error) {
	if err := t.pc.SetRemoteDescription(offer); err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("set remote description: %w", err)
	}
	answer, err := t.pc.CreateAnswer(nil)
	if err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("create answer: %w", err)
	}
	gatherComplete := webrtc.GatheringCompletePromise(t.pc)
	if err := t.pc.SetLocalDescription(answer); err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("set local description: %w", err)
	}
	select {
	case <-gatherComplete:
	case <-ctx.Done():
		return webrtc.SessionDescription{}, ctx.Err()
	}
	local := t.pc.LocalDescription()
	if local == nil {
		return webrtc.SessionDescription{}, errors.New("local description is nil")
	}
	return *local, nil
}

// ServeOfferHTTP handles a JSON POST SDP offer and responds with the JSON SDP answer.
func (t *Transport) ServeOfferHTTP(w http.ResponseWriter, r *http.Request) {
	var offer webrtc.SessionDescription
	if err := json.NewDecoder(r.Body).Decode(&offer); err != nil {
		http.Error(w, "invalid SDP offer", http.StatusBadRequest)
		return
	}
	answer, err := t.HandleOffer(r.Context(), offer)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}

// HandleDataChannelPayload processes one inbound DataChannel message,
// intercepting @pipecat-ai/small-webrtc-transport keep-alive pings ("ping: <ts>")
// and in-band signalling messages (trackStatus) before forwarding RTVI payloads
// downstream as TransportMessageFrames.
func (t *Transport) HandleDataChannelPayload(isString bool, data []byte) {
	if isString {
		s := string(data)
		// Respond to SmallWebRTCTransport keep-alive heartbeat ("ping: <ts>").
		if rest, ok := strings.CutPrefix(s, "ping:"); ok {
			t.mu.Lock()
			dc := t.dc
			t.mu.Unlock()
			if dc != nil {
				_ = dc.SendText("pong:" + rest)
			}
			return
		}
		// Intercept SmallWebRTCTransport in-band signalling messages (e.g. trackStatus).
		var sig struct {
			Type    string `json:"type"`
			Message struct {
				Type          string `json:"type"`
				ReceiverIndex int    `json:"receiver_index"`
				Enabled       bool   `json:"enabled"`
			} `json:"message"`
		}
		if json.Unmarshal(data, &sig) == nil && sig.Type == "signalling" {
			if sig.Message.Type == "trackStatus" && t.cfg.OnTrackStatus != nil {
				t.cfg.OnTrackStatus(sig.Message.ReceiverIndex, sig.Message.Enabled)
			}
			return
		}
		_ = t.input.PushFrame(context.Background(), frames.NewTransportMessageFrame(s), pipeline.Downstream)
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	_ = t.input.PushFrame(context.Background(), frames.NewTransportMessageFrame(cp), pipeline.Downstream)
}

func (t *Transport) attachDataChannel(dc *webrtc.DataChannel) {
	t.mu.Lock()
	t.dc = dc
	t.mu.Unlock()

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		t.HandleDataChannelPayload(msg.IsString, msg.Data)
	})
}

func codecForMime(mime string, fallback audio.AudioCodec) (audio.AudioCodec, bool) {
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
	decCodec, ownsDec := codecForMime(remote.Codec().MimeType, t.codec)
	if ownsDec {
		defer func() { _ = decCodec.Close() }()
	}
	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				_ = t.input.PushError(context.Background(), "webrtc read RTP failed", err, false)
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
			if !errors.Is(err, io.EOF) {
				_ = t.input.PushError(context.Background(), "webrtc read video RTP failed", err, false)
			}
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
	if len(pcm) == 0 || t.audioTrack == nil {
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
	return t.audioTrack.WriteSample(media.Sample{
		Data:     encoded,
		Duration: dur,
	})
}

func (t *Transport) writeVideoFrame(_ context.Context, img *frames.OutputImageRawFrame) error {
	if img == nil || len(img.Image) == 0 || t.videoTrack == nil {
		return nil
	}
	return t.videoTrack.WriteSample(media.Sample{
		Data:     img.Image,
		Duration: 33 * time.Millisecond,
	})
}

func (t *Transport) writeDataChannel(msg any) error {
	t.mu.Lock()
	dc := t.dc
	t.mu.Unlock()
	if dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return nil
	}
	switch v := msg.(type) {
	case string:
		return dc.SendText(v)
	case []byte:
		return dc.Send(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		return dc.SendText(string(b))
	}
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
