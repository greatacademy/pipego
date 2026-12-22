package daily

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/ebitengine/purego"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const (
	// EnvBridgeLibraryPath overrides the path to libpipego_daily.{dylib,so}.
	EnvBridgeLibraryPath = "PIPEGO_DAILY_BRIDGE_LIB_PATH"
	// EnvDailyCoreLibraryPath overrides the path to Daily's official libdaily_core.{dylib,so}.
	EnvDailyCoreLibraryPath = "PIPEGO_DAILY_CORE_LIB_PATH"

	dailyNativeABI        = 1
	dailyNativeEventJSON  = 1
	dailyNativeEventAudio = 2
	dailyNativeEventVideo = 3
)

// CallState mirrors Daily's DailyCallState enum from daily_core.h.
type CallState int32

const (
	// CallStateInitialized indicates the call client has been created and has not joined a room.
	CallStateInitialized CallState = 0
	// CallStateJoining indicates a join handshake is in progress.
	CallStateJoining CallState = 1
	// CallStateJoined indicates the bot is actively joined to the Daily room.
	CallStateJoined CallState = 2
	// CallStateLeaving indicates a leave request is in progress.
	CallStateLeaving CallState = 3
	// CallStateLeft indicates the bot has left the Daily room.
	CallStateLeft CallState = 4
)

// String returns the canonical Daily call state name.
func (s CallState) String() string {
	switch s {
	case CallStateInitialized:
		return "initialized"
	case CallStateJoining:
		return "joining"
	case CallStateJoined:
		return "joined"
	case CallStateLeaving:
		return "leaving"
	case CallStateLeft:
		return "left"
	default:
		return fmt.Sprintf("unknown(%d)", int32(s))
	}
}

// NativeCallbacks mirrors Pipecat's DailyCallbacks event handler surface.
type NativeCallbacks struct {
	OnJoined                 func(data map[string]any)
	OnLeft                   func()
	OnError                  func(msg string)
	OnCallStateUpdated       func(state string)
	OnFirstParticipantJoined func(participant map[string]any)
	OnParticipantJoined      func(participant map[string]any)
	OnParticipantLeft        func(participant map[string]any, reason string)
	OnParticipantUpdated     func(participant map[string]any)
	OnActiveSpeakerChanged   func(participant map[string]any)
	OnAppMessage             func(message any, senderID string)
	OnTranscriptionMessage   func(message map[string]any)
	OnRecordingStarted       func(status map[string]any)
	OnRecordingStopped       func(streamID string)
	OnRecordingError         func(streamID, msg string)
	OnDialinConnected        func(data map[string]any)
	OnDialinReady            func(sipEndpoint string)
	OnDialinStopped          func(data map[string]any)
	OnDialinError            func(data map[string]any)
	OnDialoutConnected       func(data map[string]any)
	OnDialoutAnswered        func(data map[string]any)
	OnDialoutStopped         func(data map[string]any)
	OnDialoutError           func(data map[string]any)
	OnDTMFEvent              func(data map[string]any)
}

// NativeConfig configures a NativeTransport backed by Daily's official
// libdaily_core WebRTC engine via zero-CGO purego.
type NativeConfig struct {
	RoomURL            string
	Token              string
	UserName           string
	AudioInSampleRate  int
	AudioOutSampleRate int
	AudioChannels      int
	AudioOutBitrate    int
	EnableAudioIn      *bool
	EnableAudioOut     *bool
	EnableVideoIn      bool
	EnableVideoOut     bool
	AutoSubscribeAudio *bool
	LogLevel           int
	// BridgeLibraryPath locates libpipego_daily.{dylib,so}, overriding PIPEGO_DAILY_BRIDGE_LIB_PATH.
	BridgeLibraryPath string
	// DailyCoreLibraryPath locates libdaily_core.{dylib,so}, overriding PIPEGO_DAILY_CORE_LIB_PATH.
	DailyCoreLibraryPath string
	Callbacks            NativeCallbacks
}

type nativeSymbols struct {
	abiVersion       func() uint32
	sessionNew       func(cfgPtr *byte, cfgLen uintptr) uintptr
	sessionFree      func(handle uintptr)
	callState        func(handle uintptr) int32
	trackIDs         func(handle uintptr, bufPtr *byte, bufCap uintptr) int32
	participantsJSON func(handle uintptr, bufPtr *byte, bufCap uintptr) int32
	command          func(handle uintptr, cmdPtr *byte, cmdLen uintptr) int64
	writeAudio       func(handle uintptr, pcmPtr *byte, pcmLen uintptr, sampleRate, channels uint32) int32
	writeVideo       func(handle uintptr, dataPtr *byte, dataLen uintptr, width, height, fmtCode uint32) int32
	pollEvent        func(handle uintptr, kindOut *uint8, metaOut *uint64, bufPtr *byte, bufCap uintptr, timeoutMs uint32) int32
}

type nativeSessionConfigWire struct {
	DailyCoreLibPath string `json:"dailyCoreLibPath"`
	SampleRate       uint32 `json:"sampleRate"`
	Channels         uint32 `json:"channels"`
	EnableVideo      bool   `json:"enableVideo"`
	LogLevel         uint32 `json:"logLevel"`
}

// NativeTransport connects PipeGo directly to real Daily.co WebRTC rooms via
// libdaily_core (loaded with zero CGO through purego + libs/transports/daily/rust),
// interoperating directly with Pipecat's Web, iOS, Android, and C++ DailyTransport SDKs.
type NativeTransport struct {
	cfg            NativeConfig
	audioInOn      bool
	audioOutOn     bool
	autoSubAudio   bool
	syms           nativeSymbols
	handle         uintptr
	bridgeLibPath  string
	coreLibPath    string
	micTrackID     string
	cameraTrackID  string
	inProc         *pipeline.BaseProcessor
	outTr          *pipeline.BaseOutputTransport
	rendererSeq    atomic.Uint64
	firstJoinFired atomic.Bool

	stateMu    sync.Mutex
	closed     bool
	pollCancel context.CancelFunc
	pollDone   chan struct{}
}

// NewNativeTransport loads libpipego_daily + libdaily_core via purego and
// allocates a Daily CallClient with custom per-session audio (and optional video) tracks.
func NewNativeTransport(cfg NativeConfig) (*NativeTransport, error) {
	if cfg.AudioInSampleRate <= 0 {
		cfg.AudioInSampleRate = 16000
	}
	if cfg.AudioOutSampleRate <= 0 {
		cfg.AudioOutSampleRate = 16000
	}
	if cfg.AudioChannels <= 0 {
		cfg.AudioChannels = 1
	}
	if cfg.AudioOutBitrate <= 0 {
		cfg.AudioOutBitrate = 96000
	}
	if cfg.UserName == "" {
		cfg.UserName = "PipeGo Bot"
	}

	audioInOn := cfg.EnableAudioIn == nil || *cfg.EnableAudioIn
	audioOutOn := cfg.EnableAudioOut == nil || *cfg.EnableAudioOut
	autoSubAudio := cfg.AutoSubscribeAudio == nil || *cfg.AutoSubscribeAudio

	bridgePath, err := resolveBridgeLibraryPath(cfg.BridgeLibraryPath)
	if err != nil {
		return nil, err
	}
	corePath, err := resolveDailyCoreLibraryPath(cfg.DailyCoreLibraryPath)
	if err != nil {
		return nil, err
	}
	syms, err := loadNativeSymbols(bridgePath)
	if err != nil {
		return nil, err
	}
	if ver := syms.abiVersion(); ver != dailyNativeABI {
		return nil, fmt.Errorf("pipego-daily ABI mismatch: got %d, want %d", ver, dailyNativeABI)
	}

	wireCfg, err := json.Marshal(nativeSessionConfigWire{
		DailyCoreLibPath: corePath,
		SampleRate:       uint32(cfg.AudioOutSampleRate),
		Channels:         uint32(cfg.AudioChannels),
		EnableVideo:      cfg.EnableVideoOut,
		LogLevel:         uint32(max(cfg.LogLevel, 0)),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal daily native config: %w", err)
	}

	handle := syms.sessionNew(unsafe.SliceData(wireCfg), uintptr(len(wireCfg)))
	runtime.KeepAlive(wireCfg)
	if handle == 0 {
		return nil, fmt.Errorf("initialize libdaily_core session failed (core=%q)", corePath)
	}

	idBuf := make([]byte, 4096)
	idLen := syms.trackIDs(handle, unsafe.SliceData(idBuf), uintptr(len(idBuf)))
	runtime.KeepAlive(idBuf)
	if idLen < 0 {
		syms.sessionFree(handle)
		return nil, errors.New("read daily custom track IDs failed")
	}
	var ids struct {
		MicrophoneTrackID string `json:"microphoneTrackId"`
		CameraTrackID     string `json:"cameraTrackId"`
	}
	if err := json.Unmarshal(idBuf[:idLen], &ids); err != nil {
		syms.sessionFree(handle)
		return nil, fmt.Errorf("decode daily track IDs: %w", err)
	}

	return newNativeTransportWithHandle(cfg, audioInOn, audioOutOn, autoSubAudio, syms, handle, bridgePath, corePath, ids.MicrophoneTrackID, ids.CameraTrackID), nil
}

func newNativeTransportWithHandle(
	cfg NativeConfig,
	audioInOn, audioOutOn, autoSubAudio bool,
	syms nativeSymbols,
	handle uintptr,
	bridgePath, corePath, micTrackID, camTrackID string,
) *NativeTransport {
	t := &NativeTransport{
		cfg:           cfg,
		audioInOn:     audioInOn,
		audioOutOn:    audioOutOn,
		autoSubAudio:  autoSubAudio,
		syms:          syms,
		handle:        handle,
		bridgeLibPath: bridgePath,
		coreLibPath:   corePath,
		micTrackID:    micTrackID,
		cameraTrackID: camTrackID,
	}
	t.inProc = pipeline.NewBaseProcessor("DailyNativeInput", func(ctx context.Context, f frames.Frame, dir pipeline.Direction) error {
		return t.inProc.PushFrame(ctx, f, dir)
	})
	t.outTr = pipeline.NewBaseOutputTransport("DailyNativeOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.AudioOutSampleRate,
		NumChannels:   cfg.AudioChannels,
		ChunkDuration: 20 * time.Millisecond,
		WriteAudio:    t.writeAudio,
		WriteVideo:    t.writeVideo,
		WriteMessage:  t.writeMessage,
		WriteDTMF:     t.writeDTMF,
	})
	return t
}

// Input returns the Daily input processor emitting InputAudioRawFrame,
// InputImageRawFrame, TransportMessageFrame, TranscriptionFrame, and InputDTMFFrame.
func (t *NativeTransport) Input() pipeline.Processor { return t.inProc }

// Output returns the paced Daily output processor sending audio, video, app-messages, and DTMF.
func (t *NativeTransport) Output() *pipeline.BaseOutputTransport { return t.outTr }

// MicrophoneTrackID returns the custom Daily audio track ID registered for this session.
func (t *NativeTransport) MicrophoneTrackID() string { return t.micTrackID }

// CameraTrackID returns the custom Daily video track ID registered for this session (when EnableVideoOut is true).
func (t *NativeTransport) CameraTrackID() string { return t.cameraTrackID }

// CallState returns the live DailyCallState reported by libdaily_core.
func (t *NativeTransport) CallState() CallState {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return CallStateLeft
	}
	return CallState(t.syms.callState(t.handle))
}

// Participants returns the decoded participants map snapshot from libdaily_core.
func (t *NativeTransport) Participants() (map[string]any, error) {
	t.stateMu.Lock()
	if t.closed || t.handle == 0 {
		t.stateMu.Unlock()
		return nil, errors.New("daily native transport is closed")
	}
	handle := t.handle
	t.stateMu.Unlock()

	buf := make([]byte, 256*1024)
	n := t.syms.participantsJSON(handle, unsafe.SliceData(buf), uintptr(len(buf)))
	runtime.KeepAlive(buf)
	if n < 0 {
		return nil, errors.New("daily participants query failed")
	}
	if n == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(buf[:n], &out); err != nil {
		return nil, fmt.Errorf("decode daily participants: %w", err)
	}
	return out, nil
}

// Join joins the configured Daily.co room using Pipecat's customTrack client_settings
// layout and starts the inbound event/audio/video polling loop.
func (t *NativeTransport) Join(ctx context.Context) error {
	if strings.TrimSpace(t.cfg.RoomURL) == "" {
		return errors.New("daily RoomURL is required")
	}
	if err := t.Start(ctx); err != nil {
		return err
	}
	if _, err := t.sendCommand(map[string]any{
		"cmd":  "set_user_name",
		"name": t.cfg.UserName,
	}); err != nil {
		return err
	}

	micSub := "unsubscribed"
	if t.audioInOn {
		micSub = "subscribed"
	}
	camSub := "unsubscribed"
	if t.cfg.EnableVideoIn {
		camSub = "subscribed"
	}
	if _, err := t.sendCommand(map[string]any{
		"cmd": "update_subscription_profiles",
		"profiles": map[string]any{
			"base": map[string]any{
				"microphone": micSub,
				"camera":     camSub,
			},
		},
	}); err != nil {
		return err
	}

	micID := t.micTrackID
	if micID == "" {
		micID = "no-microphone-track"
	}
	camID := t.cameraTrackID
	if camID == "" {
		camID = "no-camera-track"
	}
	channelConfig := "mono"
	if t.cfg.AudioChannels >= 2 {
		channelConfig = "stereo"
	}
	clientSettings := map[string]any{
		"inputs": map[string]any{
			"camera": map[string]any{
				"isEnabled": t.cfg.EnableVideoOut,
				"settings": map[string]any{
					"customTrack": map[string]any{"id": camID},
				},
			},
			"microphone": map[string]any{
				"isEnabled": t.audioOutOn,
				"settings": map[string]any{
					"customTrack": map[string]any{"id": micID},
				},
			},
		},
		"publishing": map[string]any{
			"camera": map[string]any{
				"isPublishing": t.cfg.EnableVideoOut,
				"sendSettings": map[string]any{},
			},
			"microphone": map[string]any{
				"isPublishing": t.audioOutOn,
				"sendSettings": map[string]any{
					"channelConfig": channelConfig,
					"bitrate":       t.cfg.AudioOutBitrate,
				},
			},
		},
	}

	cmd := map[string]any{
		"cmd":             "join",
		"url":             t.cfg.RoomURL,
		"client_settings": clientSettings,
	}
	if t.cfg.Token != "" {
		cmd["token"] = t.cfg.Token
	}
	_, err := t.sendCommand(cmd)
	return err
}

// Start starts polling inbound events and media frames from libdaily_core.
func (t *NativeTransport) Start(ctx context.Context) error {
	t.stateMu.Lock()
	if t.closed {
		t.stateMu.Unlock()
		return errors.New("daily native transport is closed")
	}
	if t.pollDone != nil {
		t.stateMu.Unlock()
		return nil
	}
	pollCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	t.pollCancel = cancel
	t.pollDone = done
	t.stateMu.Unlock()

	go t.pollLoop(pollCtx, done)
	return nil
}

// Leave sends a Daily leave request for the active room.
func (t *NativeTransport) Leave() error {
	_, err := t.sendCommand(map[string]any{"cmd": "leave"})
	return err
}

// SendAppMessage sends an RTVI or custom JSON app-message to participantID (or "*" / "" for broadcast).
func (t *NativeTransport) SendAppMessage(message any, participantID string) error {
	cmd := map[string]any{
		"cmd":     "send_app_message",
		"message": message,
	}
	if participantID != "" && participantID != "*" {
		cmd["participant"] = participantID
	}
	_, err := t.sendCommand(cmd)
	return err
}

// SetParticipantAudioRenderer attaches a per-participant Daily audio renderer
// so PCM16 audio for participantID is delivered as InputAudioRawFrame on Input().
func (t *NativeTransport) SetParticipantAudioRenderer(participantID, audioSource string, sampleRate int) error {
	if audioSource == "" {
		audioSource = "microphone"
	}
	if sampleRate <= 0 {
		sampleRate = t.cfg.AudioInSampleRate
	}
	_, err := t.sendCommand(map[string]any{
		"cmd":            "set_participant_audio_renderer",
		"renderer_id":    t.rendererSeq.Add(1),
		"participant_id": participantID,
		"audio_source":   audioSource,
		"sample_rate":    sampleRate,
	})
	return err
}

// SetParticipantVideoRenderer attaches a per-participant Daily video renderer
// so decoded frames for participantID are delivered as InputImageRawFrame on Input().
func (t *NativeTransport) SetParticipantVideoRenderer(participantID, videoSource, colorFormat string) error {
	if videoSource == "" {
		videoSource = "camera"
	}
	if colorFormat == "" {
		colorFormat = "RGB"
	}
	_, err := t.sendCommand(map[string]any{
		"cmd":            "set_participant_video_renderer",
		"renderer_id":    t.rendererSeq.Add(1),
		"participant_id": participantID,
		"video_source":   videoSource,
		"color_format":   colorFormat,
	})
	return err
}

// UpdateInputs updates Daily CallClient input settings.
func (t *NativeTransport) UpdateInputs(settings map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "update_inputs", "settings": settings})
	return err
}

// UpdatePublishing updates Daily CallClient publishing settings.
func (t *NativeTransport) UpdatePublishing(settings map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "update_publishing", "settings": settings})
	return err
}

// UpdateSubscriptions updates participant and/or profile subscriptions.
func (t *NativeTransport) UpdateSubscriptions(participants, profiles map[string]any) error {
	_, err := t.sendCommand(map[string]any{
		"cmd":          "update_subscriptions",
		"participants": participants,
		"profiles":     profiles,
	})
	return err
}

// StartTranscription starts Daily server-side room transcription.
func (t *NativeTransport) StartTranscription(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "start_transcription", "properties": properties})
	return err
}

// StopTranscription stops Daily server-side room transcription.
func (t *NativeTransport) StopTranscription() error {
	_, err := t.sendCommand(map[string]any{"cmd": "stop_transcription"})
	return err
}

// StartRecording starts Daily cloud recording.
func (t *NativeTransport) StartRecording(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "start_recording", "properties": properties})
	return err
}

// StopRecording stops Daily cloud recording.
func (t *NativeTransport) StopRecording(streamID string) error {
	_, err := t.sendCommand(map[string]any{"cmd": "stop_recording", "stream_id": streamID})
	return err
}

// StartDialout initiates a Daily SIP / PSTN dial-out call.
func (t *NativeTransport) StartDialout(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "start_dialout", "properties": properties})
	return err
}

// StopDialout stops an active Daily dial-out call.
func (t *NativeTransport) StopDialout(participantID string) error {
	_, err := t.sendCommand(map[string]any{"cmd": "stop_dialout", "participant_id": participantID})
	return err
}

// SendDTMF sends DTMF tones over the active Daily SIP / PSTN session.
func (t *NativeTransport) SendDTMF(tones, participantID string) error {
	props := map[string]any{"tones": tones}
	if participantID != "" {
		props["sessionId"] = participantID
	}
	_, err := t.sendCommand(map[string]any{"cmd": "send_dtmf", "properties": props})
	return err
}

// SIPCallTransfer performs a Daily SIP call transfer.
func (t *NativeTransport) SIPCallTransfer(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "sip_call_transfer", "properties": properties})
	return err
}

// SIPRefer performs a Daily SIP REFER transfer.
func (t *NativeTransport) SIPRefer(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "sip_refer", "properties": properties})
	return err
}

// StopDialin terminates a Daily SIP dial-in call.
func (t *NativeTransport) StopDialin(properties map[string]any) error {
	_, err := t.sendCommand(map[string]any{"cmd": "stop_dialin", "properties": properties})
	return err
}

// WriteAudio writes PCM16 audio directly into the custom Daily microphone source.
func (t *NativeTransport) WriteAudio(ctx context.Context, pcm []byte, sampleRate, numChannels int) error {
	return t.writeAudio(ctx, pcm, sampleRate, numChannels)
}

// Close stops polling and destroys the underlying libdaily_core CallClient and custom tracks.
func (t *NativeTransport) Close() error {
	t.stateMu.Lock()
	if t.closed {
		t.stateMu.Unlock()
		return nil
	}
	t.closed = true
	cancel := t.pollCancel
	done := t.pollDone
	handle := t.handle
	t.handle = 0
	t.stateMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if handle != 0 && t.syms.sessionFree != nil {
		t.syms.sessionFree(handle)
	}
	return nil
}

// DispatchEventJSON processes one Daily Core JSON event (such as participant-joined,
// app-message, transcription-message, dtmf-event, dialout-answered, recording-started)
// firing configured NativeCallbacks and emitting corresponding PipeGo frames on Input().
func (t *NativeTransport) DispatchEventJSON(ctx context.Context, raw []byte) {
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		return
	}
	action, _ := ev["action"].(string)
	cb := t.cfg.Callbacks

	switch action {
	case "call-state-updated":
		state, _ := ev["state"].(string)
		if cb.OnCallStateUpdated != nil {
			cb.OnCallStateUpdated(state)
		}
		if state == "joined" && cb.OnJoined != nil {
			cb.OnJoined(ev)
		}
		if state == "left" && cb.OnLeft != nil {
			cb.OnLeft()
		}
	case "error":
		msg, _ := ev["message"].(string)
		if msg == "" {
			msg = string(raw)
		}
		if cb.OnError != nil {
			cb.OnError(msg)
		}
	case "participant-joined":
		part, _ := ev["participant"].(map[string]any)
		if part == nil {
			return
		}
		partID, _ := part["id"].(string)
		isLocal := false
		if info, ok := part["info"].(map[string]any); ok {
			isLocal, _ = info["isLocal"].(bool)
		}
		if !isLocal && partID != "" && t.autoSubAudio && t.audioInOn && t.handle != 0 {
			_ = t.SetParticipantAudioRenderer(partID, "microphone", t.cfg.AudioInSampleRate)
		}
		if !isLocal && t.firstJoinFired.CompareAndSwap(false, true) && cb.OnFirstParticipantJoined != nil {
			cb.OnFirstParticipantJoined(part)
		}
		if cb.OnParticipantJoined != nil {
			cb.OnParticipantJoined(part)
		}
	case "participant-left":
		part, _ := ev["participant"].(map[string]any)
		reason, _ := ev["reason"].(string)
		if cb.OnParticipantLeft != nil {
			cb.OnParticipantLeft(part, reason)
		}
	case "participant-updated":
		part, _ := ev["participant"].(map[string]any)
		if cb.OnParticipantUpdated != nil {
			cb.OnParticipantUpdated(part)
		}
	case "active-speaker-changed":
		part, _ := ev["participant"].(map[string]any)
		if cb.OnActiveSpeakerChanged != nil {
			cb.OnActiveSpeakerChanged(part)
		}
	case "app-message":
		data := ev["data"]
		from, _ := ev["from"].(string)
		if cb.OnAppMessage != nil {
			cb.OnAppMessage(data, from)
		}
		if data != nil {
			_ = t.inProc.PushFrame(ctx, frames.NewTransportMessageFrame(data), pipeline.Downstream)
		}
	case "transcription-message":
		if cb.OnTranscriptionMessage != nil {
			cb.OnTranscriptionMessage(ev)
		}
		text, _ := ev["text"].(string)
		userID, _ := ev["participantId"].(string)
		if text != "" {
			isFinal := true
			if rawResp, ok := ev["rawResponse"].(map[string]any); ok {
				if v, ok := rawResp["is_final"].(bool); ok {
					isFinal = v
				}
			}
			if isFinal {
				_ = t.inProc.PushFrame(ctx, frames.NewTranscriptionFrame(text, userID, ""), pipeline.Downstream)
			} else {
				_ = t.inProc.PushFrame(ctx, frames.NewInterimTranscriptionFrame(text, userID, ""), pipeline.Downstream)
			}
		}
	case "recording-started":
		if cb.OnRecordingStarted != nil {
			cb.OnRecordingStarted(ev)
		}
	case "recording-stopped":
		streamID, _ := ev["streamId"].(string)
		if cb.OnRecordingStopped != nil {
			cb.OnRecordingStopped(streamID)
		}
	case "recording-error":
		streamID, _ := ev["streamId"].(string)
		msg, _ := ev["message"].(string)
		if cb.OnRecordingError != nil {
			cb.OnRecordingError(streamID, msg)
		}
	case "dialin-connected":
		if cb.OnDialinConnected != nil {
			cb.OnDialinConnected(ev)
		}
	case "dialin-ready":
		ep, _ := ev["sipEndpoint"].(string)
		if cb.OnDialinReady != nil {
			cb.OnDialinReady(ep)
		}
	case "dialin-stopped":
		if cb.OnDialinStopped != nil {
			cb.OnDialinStopped(ev)
		}
	case "dialin-error":
		if cb.OnDialinError != nil {
			cb.OnDialinError(ev)
		}
	case "dialout-connected":
		if cb.OnDialoutConnected != nil {
			cb.OnDialoutConnected(ev)
		}
	case "dialout-answered":
		if cb.OnDialoutAnswered != nil {
			cb.OnDialoutAnswered(ev)
		}
	case "dialout-stopped":
		if cb.OnDialoutStopped != nil {
			cb.OnDialoutStopped(ev)
		}
	case "dialout-error":
		if cb.OnDialoutError != nil {
			cb.OnDialoutError(ev)
		}
	case "dtmf-event":
		if cb.OnDTMFEvent != nil {
			cb.OnDTMFEvent(ev)
		}
		if tones, ok := ev["tones"].(string); ok {
			for _, r := range tones {
				_ = t.inProc.PushFrame(ctx, frames.NewInputDTMFFrame(string(r)), pipeline.Downstream)
			}
		}
	}
}

func (t *NativeTransport) pollLoop(ctx context.Context, done chan struct{}) {
	defer close(done)

	buf := make([]byte, 4*1024*1024)
	for {
		if ctx.Err() != nil {
			return
		}
		t.stateMu.Lock()
		if t.closed || t.handle == 0 {
			t.stateMu.Unlock()
			return
		}
		handle := t.handle
		t.stateMu.Unlock()

		var kind uint8
		var meta uint64
		n := t.syms.pollEvent(handle, &kind, &meta, unsafe.SliceData(buf), uintptr(len(buf)), 25)
		runtime.KeepAlive(buf)
		if n < 0 {
			return
		}
		if n == 0 && kind == 0 {
			continue
		}

		payload := make([]byte, n)
		copy(payload, buf[:n])

		switch kind {
		case dailyNativeEventJSON:
			t.DispatchEventJSON(ctx, payload)
		case dailyNativeEventAudio:
			t.dispatchAudioPayload(ctx, meta, payload)
		case dailyNativeEventVideo:
			t.dispatchVideoPayload(ctx, meta, payload)
		}
	}
}

func (t *NativeTransport) dispatchAudioPayload(ctx context.Context, meta uint64, payload []byte) {
	if len(payload) < 2 {
		return
	}
	peerLen := int(binary.LittleEndian.Uint16(payload[:2]))
	if 2+peerLen > len(payload) {
		return
	}
	pcm := payload[2+peerLen:]
	sr := int(meta >> 16)
	ch := int(meta & 0xFFFF)
	if sr <= 0 {
		sr = t.cfg.AudioInSampleRate
	}
	if ch <= 0 {
		ch = t.cfg.AudioChannels
	}
	_ = t.inProc.PushFrame(ctx, frames.NewInputAudioRawFrame(pcm, sr, ch), pipeline.Downstream)
}

func (t *NativeTransport) dispatchVideoPayload(ctx context.Context, meta uint64, payload []byte) {
	if len(payload) < 4 {
		return
	}
	peerLen := int(binary.LittleEndian.Uint16(payload[:2]))
	off := 2 + peerLen
	if off+2 > len(payload) {
		return
	}
	fmtLen := int(binary.LittleEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+fmtLen > len(payload) {
		return
	}
	colorFmt := string(payload[off : off+fmtLen])
	img := payload[off+fmtLen:]
	w := int(meta >> 16)
	h := int(meta & 0xFFFF)
	_ = t.inProc.PushFrame(ctx, frames.NewInputImageRawFrame(img, w, h, colorFmt), pipeline.Downstream)
}

func (t *NativeTransport) sendCommand(cmd map[string]any) (int64, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return 0, fmt.Errorf("marshal daily command: %w", err)
	}
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return 0, errors.New("daily native transport is closed")
	}
	id := t.syms.command(t.handle, unsafe.SliceData(raw), uintptr(len(raw)))
	runtime.KeepAlive(raw)
	if id < 0 {
		return 0, fmt.Errorf("daily native command %v failed", cmd["cmd"])
	}
	return id, nil
}

func (t *NativeTransport) writeAudio(_ context.Context, pcm []byte, sampleRate, numChannels int) error {
	if sampleRate <= 0 {
		sampleRate = t.cfg.AudioOutSampleRate
	}
	if numChannels <= 0 {
		numChannels = t.cfg.AudioChannels
	}
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return errors.New("daily native transport is closed")
	}
	var ptr *byte
	if len(pcm) > 0 {
		ptr = unsafe.SliceData(pcm)
	}
	rc := t.syms.writeAudio(t.handle, ptr, uintptr(len(pcm)), uint32(sampleRate), uint32(numChannels))
	runtime.KeepAlive(pcm)
	if rc != 0 {
		return errors.New("daily native write audio failed")
	}
	return nil
}

func (t *NativeTransport) writeVideo(_ context.Context, img *frames.OutputImageRawFrame) error {
	if img == nil || len(img.Image) == 0 {
		return nil
	}
	var fmtCode uint32
	switch strings.ToUpper(strings.TrimSpace(img.Format)) {
	case "RGBA":
		fmtCode = 1
	case "I420":
		fmtCode = 2
	case "BGRA":
		fmtCode = 3
	default:
		fmtCode = 0 // RGB
	}
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.closed || t.handle == 0 {
		return errors.New("daily native transport is closed")
	}
	rc := t.syms.writeVideo(
		t.handle,
		unsafe.SliceData(img.Image),
		uintptr(len(img.Image)),
		uint32(max(img.Width, 0)),
		uint32(max(img.Height, 0)),
		fmtCode,
	)
	runtime.KeepAlive(img.Image)
	if rc != 0 {
		return errors.New("daily native write video failed")
	}
	return nil
}

func (t *NativeTransport) writeMessage(_ context.Context, msg any, _ bool) error {
	return t.SendAppMessage(msg, "")
}

func (t *NativeTransport) writeDTMF(_ context.Context, digit string) error {
	return t.SendDTMF(digit, "")
}

func resolveBridgeLibraryPath(explicit string) (string, error) {
	if explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			return "", fmt.Errorf("daily bridge library %q: %w", explicit, err)
		}
		return explicit, nil
	}
	if envPath := os.Getenv(EnvBridgeLibraryPath); envPath != "" {
		if _, err := os.Stat(envPath); err != nil {
			return "", fmt.Errorf("%s=%q: %w", EnvBridgeLibraryPath, envPath, err)
		}
		return envPath, nil
	}
	libName := "libpipego_daily.so"
	if runtime.GOOS == "darwin" {
		libName = "libpipego_daily.dylib"
	}
	candidates := []string{
		filepath.Join("rust", "target", "release", libName),
		filepath.Join("rust", "target", "debug", libName),
		filepath.Join("libs", "transports", "daily", "rust", "target", "release", libName),
		filepath.Join("libs", "transports", "daily", "rust", "target", "debug", libName),
	}
	if _, srcFile, _, ok := runtime.Caller(0); ok {
		dir := filepath.Dir(srcFile)
		candidates = append(candidates,
			filepath.Join(dir, "rust", "target", "release", libName),
			filepath.Join(dir, "rust", "target", "debug", libName),
		)
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	return "", fmt.Errorf("pipego-daily bridge library %q not found (build libs/transports/daily/rust or set %s)", libName, EnvBridgeLibraryPath)
}

func resolveDailyCoreLibraryPath(explicit string) (string, error) {
	if explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			return "", fmt.Errorf("libdaily_core %q: %w", explicit, err)
		}
		return explicit, nil
	}
	if envPath := os.Getenv(EnvDailyCoreLibraryPath); envPath != "" {
		if _, err := os.Stat(envPath); err != nil {
			return "", fmt.Errorf("%s=%q: %w", EnvDailyCoreLibraryPath, envPath, err)
		}
		return envPath, nil
	}
	libName := "libdaily_core.so"
	if runtime.GOOS == "darwin" {
		libName = "libdaily_core.dylib"
	}
	for _, p := range []string{
		filepath.Join("/usr/local/lib", libName),
		filepath.Join("/opt/homebrew/lib", libName),
		filepath.Join("/usr/lib", libName),
	} {
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
	}
	return "", fmt.Errorf("daily core library %q not found (download daily-co/daily-core-sdk and set %s)", libName, EnvDailyCoreLibraryPath)
}

func loadNativeSymbols(libPath string) (nativeSymbols, error) {
	handle, err := purego.Dlopen(libPath, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return nativeSymbols{}, fmt.Errorf("dlopen daily bridge library %q: %w", libPath, err)
	}
	var syms nativeSymbols
	purego.RegisterLibFunc(&syms.abiVersion, handle, "pipego_daily_abi_version")
	purego.RegisterLibFunc(&syms.sessionNew, handle, "pipego_daily_session_new")
	purego.RegisterLibFunc(&syms.sessionFree, handle, "pipego_daily_session_free")
	purego.RegisterLibFunc(&syms.callState, handle, "pipego_daily_call_state")
	purego.RegisterLibFunc(&syms.trackIDs, handle, "pipego_daily_track_ids")
	purego.RegisterLibFunc(&syms.participantsJSON, handle, "pipego_daily_participants_json")
	purego.RegisterLibFunc(&syms.command, handle, "pipego_daily_command")
	purego.RegisterLibFunc(&syms.writeAudio, handle, "pipego_daily_write_audio")
	purego.RegisterLibFunc(&syms.writeVideo, handle, "pipego_daily_write_video")
	purego.RegisterLibFunc(&syms.pollEvent, handle, "pipego_daily_poll_event")
	return syms, nil
}
