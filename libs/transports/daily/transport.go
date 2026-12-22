package daily

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/greatacademy/pipego/libs/audio"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

const defaultAPIBaseURL = "https://api.daily.co/v1"

// Room describes a Daily.co room resource returned by the Daily REST API.
type Room struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	URL     string `json:"url"`
	Privacy string `json:"privacy"`
}

// CreateRoomParams configures Daily room creation.
type CreateRoomParams struct {
	Name       string         `json:"name,omitempty"`
	Privacy    string         `json:"privacy,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
}

// MeetingTokenParams configures a Daily meeting token request.
type MeetingTokenParams struct {
	RoomName  string `json:"room_name"`
	UserName  string `json:"user_name,omitempty"`
	IsOwner   bool   `json:"is_owner,omitempty"`
	ExpiresAt int64  `json:"exp,omitempty"`
}

// RESTClient interacts with Daily's REST v1 API for rooms, tokens, and SIP/dial-out management.
type RESTClient struct {
	apiKey  string
	baseURL string
	client  *http.Client
}

// NewRESTClient creates a Daily REST API client.
func NewRESTClient(apiKey, baseURL string, httpClient *http.Client) *RESTClient {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultAPIBaseURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &RESTClient{
		apiKey:  apiKey,
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  httpClient,
	}
}

// CreateRoom creates a Daily room via POST /rooms.
func (c *RESTClient) CreateRoom(ctx context.Context, params CreateRoomParams) (*Room, error) {
	body, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("marshal daily room request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/rooms", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build daily room request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("daily create room request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("daily create room status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var room Room
	if err := json.NewDecoder(resp.Body).Decode(&room); err != nil {
		return nil, fmt.Errorf("decode daily room: %w", err)
	}
	return &room, nil
}

// CreateMeetingToken creates a signed Daily meeting token via POST /meeting-tokens.
func (c *RESTClient) CreateMeetingToken(ctx context.Context, params MeetingTokenParams) (string, error) {
	payload := map[string]any{
		"properties": map[string]any{
			"room_name": params.RoomName,
			"user_name": params.UserName,
			"is_owner":  params.IsOwner,
		},
	}
	if params.ExpiresAt > 0 {
		payload["properties"].(map[string]any)["exp"] = params.ExpiresAt
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal daily token request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/meeting-tokens", bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("build daily token request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("daily create token request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("daily create token status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode daily token: %w", err)
	}
	return out.Token, nil
}

// WirePacket is the signaling/media envelope exchanged over Daily WebSocket bridge sessions.
type WirePacket struct {
	Type          string `json:"type"` // "audio", "video", "app-message", "participant-joined", "participant-left", "dtmf"
	ParticipantID string `json:"participant_id,omitempty"`
	SampleRate    int    `json:"sample_rate,omitempty"`
	Channels      int    `json:"channels,omitempty"`
	Width         int    `json:"width,omitempty"`
	Height        int    `json:"height,omitempty"`
	Format        string `json:"format,omitempty"`
	DataBase64    string `json:"data_b64,omitempty"`
	Codec         string `json:"codec,omitempty"` // "pcm16", "opus", "g722", "pcmu", "pcma"
	Digit         string `json:"digit,omitempty"`
	Payload       any    `json:"payload,omitempty"`
}

// Config configures a Daily room transport.
type Config struct {
	RoomURL          string
	Token            string
	BridgeWSURL      string
	BotName          string
	AudioInEnabled   bool
	AudioOutEnabled  bool
	VideoInEnabled   bool
	VideoOutEnabled  bool
	SampleRate       int
	Codec            audio.AudioCodec
	OnParticipantIn  func(participantID string)
	OnParticipantOut func(participantID string)
}

// Transport bridges a Daily room session into Pipego Input() and Output() pipeline processors.
type Transport struct {
	cfg    Config
	inProc *pipeline.BaseProcessor
	outTr  *pipeline.BaseOutputTransport

	mu      sync.Mutex
	wsConn  *websocket.Conn
	outSink func(WirePacket) error
}

// NewTransport constructs a Daily Transport with paced audio output, video frame support,
// app-message transport frames, and interruption queue flushing.
func NewTransport(cfg Config) *Transport {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	t := &Transport{cfg: cfg}
	t.inProc = pipeline.NewBaseProcessor("DailyInput", func(ctx context.Context, f frames.Frame, dir pipeline.Direction) error {
		return t.inProc.PushFrame(ctx, f, dir)
	})
	t.outTr = pipeline.NewBaseOutputTransport("DailyOutput", pipeline.OutputTransportConfig{
		SampleRate:    cfg.SampleRate,
		NumChannels:   1,
		ChunkDuration: 20 * time.Millisecond,
		WriteAudio:    t.writePacedAudio,
		WriteVideo:    t.writeVideoFrame,
		WriteMessage:  t.writeAppMessage,
		WriteDTMF:     t.writeDTMF,
	})
	return t
}

// Input returns the pipeline input processor emitting inbound audio, video, and app-message frames.
func (t *Transport) Input() pipeline.Processor { return t.inProc }

// Output returns the paced pipeline output processor with InterruptionFrame buffer flushing.
func (t *Transport) Output() *pipeline.BaseOutputTransport { return t.outTr }

// SetPacketSink attaches an in-process packet sink (useful for deterministic unit tests or custom bridges).
func (t *Transport) SetPacketSink(fn func(WirePacket) error) {
	t.mu.Lock()
	t.outSink = fn
	t.mu.Unlock()
}

// Connect dials BridgeWSURL (if configured) and starts receiving room media/signaling packets.
func (t *Transport) Connect(ctx context.Context) error {
	if strings.TrimSpace(t.cfg.BridgeWSURL) == "" {
		return errors.New("daily bridge websocket url is empty")
	}
	opts := &websocket.DialOptions{}
	if t.cfg.Token != "" {
		opts.HTTPHeader = http.Header{"Authorization": []string{"Bearer " + t.cfg.Token}}
	}
	conn, _, err := websocket.Dial(ctx, t.cfg.BridgeWSURL, opts)
	if err != nil {
		return fmt.Errorf("dial daily bridge: %w", err)
	}
	t.mu.Lock()
	t.wsConn = conn
	t.mu.Unlock()

	go t.readLoop(ctx, conn)
	return nil
}

// Close closes any active Daily WebSocket bridge connection.
func (t *Transport) Close() error {
	t.mu.Lock()
	conn := t.wsConn
	t.wsConn = nil
	t.mu.Unlock()
	if conn != nil {
		return conn.Close(websocket.StatusNormalClosure, "daily session closed")
	}
	return nil
}

// IngestPacket decodes a Daily WirePacket and injects the corresponding frame into Input().
func (t *Transport) IngestPacket(ctx context.Context, pkt WirePacket) error {
	switch pkt.Type {
	case "participant-joined":
		if t.cfg.OnParticipantIn != nil {
			t.cfg.OnParticipantIn(pkt.ParticipantID)
		}
	case "participant-left":
		if t.cfg.OnParticipantOut != nil {
			t.cfg.OnParticipantOut(pkt.ParticipantID)
		}
	case "audio":
		if !t.cfg.AudioInEnabled {
			return nil
		}
		raw, err := base64.StdEncoding.DecodeString(pkt.DataBase64)
		if err != nil {
			return fmt.Errorf("decode daily audio b64: %w", err)
		}
		pcm := raw
		sr := pkt.SampleRate
		if t.cfg.Codec != nil && pkt.Codec != "" && pkt.Codec != "pcm16" {
			pcm, err = t.cfg.Codec.Decode(raw)
			if err != nil {
				return fmt.Errorf("decode daily %s audio: %w", pkt.Codec, err)
			}
			sr = t.cfg.Codec.SampleRate()
		}
		if sr <= 0 {
			sr = t.cfg.SampleRate
		}
		ch := pkt.Channels
		if ch <= 0 {
			ch = 1
		}
		return t.inProc.PushFrame(ctx, frames.NewInputAudioRawFrame(pcm, sr, ch), pipeline.Downstream)
	case "video":
		if !t.cfg.VideoInEnabled {
			return nil
		}
		raw, err := base64.StdEncoding.DecodeString(pkt.DataBase64)
		if err != nil {
			return fmt.Errorf("decode daily video b64: %w", err)
		}
		return t.inProc.PushFrame(ctx, frames.NewInputImageRawFrame(raw, pkt.Width, pkt.Height, pkt.Format), pipeline.Downstream)
	case "app-message":
		return t.inProc.PushFrame(ctx, frames.NewTransportMessageFrame(pkt.Payload), pipeline.Downstream)
	case "dtmf":
		return t.inProc.PushFrame(ctx, frames.NewInputDTMFFrame(pkt.Digit), pipeline.Downstream)
	}
	return nil
}

func (t *Transport) readLoop(ctx context.Context, conn *websocket.Conn) {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var pkt WirePacket
		if err := json.Unmarshal(data, &pkt); err == nil {
			_ = t.IngestPacket(ctx, pkt)
		}
	}
}

func (t *Transport) sendPacket(ctx context.Context, pkt WirePacket) error {
	t.mu.Lock()
	sink := t.outSink
	conn := t.wsConn
	t.mu.Unlock()

	if sink != nil {
		return sink(pkt)
	}
	if conn == nil {
		return nil
	}
	raw, err := json.Marshal(pkt)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, raw)
}

func (t *Transport) writePacedAudio(ctx context.Context, pcm []byte, sampleRate, channels int) error {
	if !t.cfg.AudioOutEnabled {
		return nil
	}
	payload := pcm
	codecName := "pcm16"
	if t.cfg.Codec != nil {
		enc, err := t.cfg.Codec.Encode(pcm)
		if err != nil {
			return err
		}
		payload = enc
		codecName = t.cfg.Codec.Name()
	}
	return t.sendPacket(ctx, WirePacket{
		Type:       "audio",
		SampleRate: sampleRate,
		Channels:   channels,
		Codec:      codecName,
		DataBase64: base64.StdEncoding.EncodeToString(payload),
	})
}

func (t *Transport) writeVideoFrame(ctx context.Context, img *frames.OutputImageRawFrame) error {
	if !t.cfg.VideoOutEnabled || img == nil {
		return nil
	}
	return t.sendPacket(ctx, WirePacket{
		Type:       "video",
		Width:      img.Width,
		Height:     img.Height,
		Format:     img.Format,
		DataBase64: base64.StdEncoding.EncodeToString(img.Image),
	})
}

func (t *Transport) writeAppMessage(ctx context.Context, payload any, _ bool) error {
	return t.sendPacket(ctx, WirePacket{
		Type:    "app-message",
		Payload: payload,
	})
}

func (t *Transport) writeDTMF(ctx context.Context, digit string) error {
	return t.sendPacket(ctx, WirePacket{
		Type:  "dtmf",
		Digit: digit,
	})
}
