package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Config configures a Pion WebRTC Transport.
type Config struct {
	ICEServers              []webrtc.ICEServer
	InputSampleRate         int
	Resampler               audio.Resampler
	EnableVideo             bool
	OnConnectionStateChange func(webrtc.PeerConnectionState)
}

// Transport bridges a Pion WebRTC PeerConnection (audio/video tracks + DataChannel)
// to PipeGo Input and Output pipeline processors.
type Transport struct {
	cfg Config

	mu         sync.Mutex
	pc         *webrtc.PeerConnection
	audioTrack *webrtc.TrackLocalStaticSample
	videoTrack *webrtc.TrackLocalStaticSample
	dc         *webrtc.DataChannel

	input  *inputProcessor
	output *outputProcessor
}

// NewTransport creates a Pion WebRTC Transport with an outbound PCMU audio track.
func NewTransport(cfg Config) (*Transport, error) {
	if cfg.InputSampleRate <= 0 {
		cfg.InputSampleRate = 16000
	}
	if cfg.Resampler == nil {
		cfg.Resampler = audio.LinearResampler{}
	}

	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: cfg.ICEServers,
	})
	if err != nil {
		return nil, fmt.Errorf("new peer connection: %w", err)
	}

	audioTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU, ClockRate: 8000, Channels: 1},
		"audio",
		"pipego",
	)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("new audio track: %w", err)
	}
	if _, err := pc.AddTrack(audioTrack); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("add audio track: %w", err)
	}

	var videoTrack *webrtc.TrackLocalStaticSample
	if cfg.EnableVideo {
		videoTrack, err = webrtc.NewTrackLocalStaticSample(
			webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			"video",
			"pipego",
		)
		if err != nil {
			_ = pc.Close()
			return nil, fmt.Errorf("new video track: %w", err)
		}
		if _, err := pc.AddTrack(videoTrack); err != nil {
			_ = pc.Close()
			return nil, fmt.Errorf("add video track: %w", err)
		}
	}

	t := &Transport{
		cfg:        cfg,
		pc:         pc,
		audioTrack: audioTrack,
		videoTrack: videoTrack,
	}
	if cfg.OnConnectionStateChange != nil {
		pc.OnConnectionStateChange(cfg.OnConnectionStateChange)
	}
	t.input = &inputProcessor{transport: t}
	t.input.BaseProcessor = pipeline.NewBaseProcessor("WebRTCInput", t.input.handleFrame)

	t.output = &outputProcessor{transport: t}
	t.output.BaseProcessor = pipeline.NewBaseProcessor("WebRTCOutput", t.output.handleFrame)

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		t.attachDataChannel(dc)
	})
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if remote.Kind() == webrtc.RTPCodecTypeAudio {
			t.input.Go(func() {
				t.readAudioTrack(remote)
			})
		}
	})

	return t, nil
}

// Input returns the pipeline processor receiving frames from the WebRTC peer.
func (t *Transport) Input() pipeline.Processor { return t.input }

// Output returns the pipeline processor sending frames to the WebRTC peer.
func (t *Transport) Output() pipeline.Processor { return t.output }

// PeerConnection returns the underlying Pion PeerConnection.
func (t *Transport) PeerConnection() *webrtc.PeerConnection { return t.pc }

// Close closes the underlying PeerConnection.
func (t *Transport) Close() error {
	t.mu.Lock()
	pc := t.pc
	t.pc = nil
	t.mu.Unlock()
	if pc == nil {
		return nil
	}
	return pc.Close()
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

func (t *Transport) attachDataChannel(dc *webrtc.DataChannel) {
	t.mu.Lock()
	t.dc = dc
	t.mu.Unlock()

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		var payload any
		if msg.IsString {
			payload = string(msg.Data)
		} else {
			cp := make([]byte, len(msg.Data))
			copy(cp, msg.Data)
			payload = cp
		}
		_ = t.input.PushFrame(context.Background(), frames.NewTransportMessageFrame(payload), pipeline.Downstream)
	})
}

func (t *Transport) readAudioTrack(remote *webrtc.TrackRemote) {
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
			if err := out.writeDataChannel(f.Message); err != nil {
				return err
			}
		case *frames.TransportMessageUrgentFrame:
			if err := out.writeDataChannel(f.Message); err != nil {
				return err
			}
		case *frames.EndFrame:
			_ = out.transport.Close()
		}
	}
	return out.PushFrame(ctx, frame, dir)
}

func (out *outputProcessor) writeAudio(pcm []byte, sampleRate int) error {
	if len(pcm) == 0 || out.transport.audioTrack == nil {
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
	return out.transport.audioTrack.WriteSample(media.Sample{
		Data:     ulaw,
		Duration: dur,
	})
}

func (out *outputProcessor) writeDataChannel(msg any) error {
	out.transport.mu.Lock()
	dc := out.transport.dc
	out.transport.mu.Unlock()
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
