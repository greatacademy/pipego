package rtvi

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sync"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// Label is the wire protocol label for RTVI v1 messages.
const Label = "rtvi-ai"

// Version is the RTVI protocol version advertised in bot-ready.
const Version = "1.0.0"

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

// NewReply constructs a correlated RTVI response message preserving reqID.
func NewReply(reqID, msgType string, data any) Message {
	return Message{Label: Label, ID: reqID, Type: msgType, Data: data}
}

// ConfigOption represents one configurable option within an RTVI service (e.g. voice, model, stop_secs).
type ConfigOption struct {
	Name  string `json:"name"`
	Type  string `json:"type,omitempty"` // "string", "number", "bool", "array", "object"
	Value any    `json:"value,omitempty"`
}

// ServiceConfig describes the current or available configuration for one pipeline service (stt, llm, tts, vad).
type ServiceConfig struct {
	Service string         `json:"service"`
	Options []ConfigOption `json:"options"`
}

// ConfigUpdateHandler applies runtime option changes requested by an RTVI `update-config` message.
type ConfigUpdateHandler func(ctx context.Context, options []ConfigOption) error

// ActionArgument describes one typed parameter of an RTVI callable action.
type ActionArgument struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// ActionSpec describes a server-side RTVI action exposed via `describe-actions` and invoked via `action`.
type ActionSpec struct {
	Service   string                                                      `json:"service"`
	Action    string                                                      `json:"action"`
	Arguments []ActionArgument                                            `json:"arguments,omitempty"`
	Handler   func(ctx context.Context, args map[string]any) (any, error) `json:"-"`
}

// ContextAppender appends RTVI `append-to-context` messages directly into an LLM Context.
type ContextAppender func(ctx context.Context, role, content string, runImmediately bool) error

// ClientMessageHandler handles custom `client-message` payloads sent by RTVI web/mobile SDKs.
type ClientMessageHandler func(ctx context.Context, msgType string, data any) (any, error)

// Processor handles the full RTVI v1 client message suite (`client-ready`, `describe-config`,
// `get-config`, `update-config`, `describe-actions`, `action`, `send-text`, `append-to-context`,
// `client-message`, `llm-function-call-result`, `disconnect-bot`) and emits corresponding frames.
type Processor struct {
	*pipeline.BaseProcessor
	onClientReady   func(ctx context.Context) error
	contextAppender ContextAppender
	onClientMessage ClientMessageHandler

	mu             sync.RWMutex
	configs        map[string]ServiceConfig
	configOrder    []string
	configUpdaters map[string]ConfigUpdateHandler
	actions        map[string]ActionSpec
	actionOrder    []string
}

// NewProcessor creates an RTVIProcessor.
func NewProcessor(onClientReady func(ctx context.Context) error) *Processor {
	rp := &Processor{
		onClientReady:  onClientReady,
		configs:        make(map[string]ServiceConfig),
		configUpdaters: make(map[string]ConfigUpdateHandler),
		actions:        make(map[string]ActionSpec),
	}
	rp.BaseProcessor = pipeline.NewBaseProcessor("RTVIProcessor", rp.handleFrame)
	return rp
}

// SetContextAppender registers a callback to handle RTVI `append-to-context` messages.
func (rp *Processor) SetContextAppender(fn ContextAppender) {
	rp.mu.Lock()
	rp.contextAppender = fn
	rp.mu.Unlock()
}

// SetClientMessageHandler registers a callback for custom RTVI `client-message` requests.
func (rp *Processor) SetClientMessageHandler(fn ClientMessageHandler) {
	rp.mu.Lock()
	rp.onClientMessage = fn
	rp.mu.Unlock()
}

// RegisterServiceConfig registers a service's runtime configuration and optional live updater.
func (rp *Processor) RegisterServiceConfig(cfg ServiceConfig, updater ConfigUpdateHandler) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	if _, exists := rp.configs[cfg.Service]; !exists {
		rp.configOrder = append(rp.configOrder, cfg.Service)
	}
	rp.configs[cfg.Service] = cfg
	if updater != nil {
		rp.configUpdaters[cfg.Service] = updater
	}
}

// RegisterAction exposes an RTVI action discoverable via `describe-actions` and callable via `action`.
func (rp *Processor) RegisterAction(spec ActionSpec) {
	key := spec.Service + ":" + spec.Action
	rp.mu.Lock()
	defer rp.mu.Unlock()
	if _, exists := rp.actions[key]; !exists {
		rp.actionOrder = append(rp.actionOrder, key)
	}
	rp.actions[key] = spec
}

func (rp *Processor) snapshotConfigs() []ServiceConfig {
	rp.mu.RLock()
	defer rp.mu.RUnlock()
	out := make([]ServiceConfig, 0, len(rp.configOrder))
	for _, name := range rp.configOrder {
		c := rp.configs[name]
		opts := make([]ConfigOption, len(c.Options))
		copy(opts, c.Options)
		out = append(out, ServiceConfig{Service: c.Service, Options: opts})
	}
	return out
}

func (rp *Processor) snapshotActions() []ActionSpec {
	rp.mu.RLock()
	defer rp.mu.RUnlock()
	out := make([]ActionSpec, 0, len(rp.actionOrder))
	for _, k := range rp.actionOrder {
		out = append(out, rp.actions[k])
	}
	return out
}

func (rp *Processor) sendReply(ctx context.Context, msg Message) error {
	return rp.PushFrame(ctx, frames.NewTransportMessageUrgentFrame(msg), pipeline.Downstream)
}

func (rp *Processor) sendErrorReply(ctx context.Context, reqID, errMsg string, fatal bool) error {
	return rp.sendReply(ctx, NewReply(reqID, "error-response", map[string]any{
		"error": errMsg,
		"fatal": fatal,
	}))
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
		if err := rp.sendReply(ctx, NewReply(msg.ID, "bot-ready", map[string]any{
			"version": Version,
			"config":  rp.snapshotConfigs(),
		})); err != nil {
			return err
		}
		if rp.onClientReady != nil {
			return rp.onClientReady(ctx)
		}
		return nil

	case "describe-config":
		return rp.sendReply(ctx, NewReply(msg.ID, "config-available", map[string]any{
			"config": rp.snapshotConfigs(),
		}))

	case "get-config":
		return rp.sendReply(ctx, NewReply(msg.ID, "config", map[string]any{
			"config": rp.snapshotConfigs(),
		}))

	case "update-config":
		return rp.handleUpdateConfig(ctx, msg)

	case "describe-actions":
		return rp.sendReply(ctx, NewReply(msg.ID, "actions-available", map[string]any{
			"actions": rp.snapshotActions(),
		}))

	case "action":
		return rp.handleAction(ctx, msg)

	case "send-text":
		if m, ok := msg.Data.(map[string]any); ok {
			content, _ := m["content"].(string)
			if content == "" {
				content, _ = m["text"].(string)
			}
			if content != "" {
				return rp.PushFrame(ctx, frames.NewTranscriptionFrame(content, "client", ""), pipeline.Downstream)
			}
		}
		return nil

	case "append-to-context":
		return rp.handleAppendToContext(ctx, msg)

	case "client-message":
		return rp.handleClientMessage(ctx, msg)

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

func (rp *Processor) handleUpdateConfig(ctx context.Context, msg Message) error {
	m, ok := msg.Data.(map[string]any)
	if !ok {
		return rp.sendErrorReply(ctx, msg.ID, "invalid update-config data", false)
	}
	interrupt, _ := m["interrupt"].(bool)
	if interrupt {
		_ = rp.BroadcastInterruption(ctx)
	}
	rawCfg, _ := m["config"].([]any)
	for _, item := range rawCfg {
		entry, ok := item.(map[string]any)
		if !ok {
			continue
		}
		svc, _ := entry["service"].(string)
		rawOpts, _ := entry["options"].([]any)
		var parsedOpts []ConfigOption
		for _, ro := range rawOpts {
			if om, ok := ro.(map[string]any); ok {
				name, _ := om["name"].(string)
				if name != "" {
					parsedOpts = append(parsedOpts, ConfigOption{Name: name, Value: om["value"]})
				}
			}
		}
		rp.mu.RLock()
		updater := rp.configUpdaters[svc]
		rp.mu.RUnlock()
		if updater != nil {
			if err := updater(ctx, parsedOpts); err != nil {
				return rp.sendErrorReply(ctx, msg.ID, fmt.Sprintf("update %s failed: %v", svc, err), false)
			}
		}
		rp.applyStoredOptions(svc, parsedOpts)
	}
	return rp.sendReply(ctx, NewReply(msg.ID, "config", map[string]any{
		"config": rp.snapshotConfigs(),
	}))
}

func (rp *Processor) applyStoredOptions(svc string, updates []ConfigOption) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	cur, ok := rp.configs[svc]
	if !ok {
		cur = ServiceConfig{Service: svc}
		rp.configOrder = append(rp.configOrder, svc)
	}
	for _, u := range updates {
		replaced := false
		for i := range cur.Options {
			if cur.Options[i].Name == u.Name {
				cur.Options[i].Value = u.Value
				replaced = true
				break
			}
		}
		if !replaced {
			cur.Options = append(cur.Options, u)
		}
	}
	rp.configs[svc] = cur
}

func (rp *Processor) handleAction(ctx context.Context, msg Message) error {
	m, ok := msg.Data.(map[string]any)
	if !ok {
		return rp.sendErrorReply(ctx, msg.ID, "invalid action payload", false)
	}
	svc, _ := m["service"].(string)
	act, _ := m["action"].(string)
	key := svc + ":" + act

	rp.mu.RLock()
	spec, exists := rp.actions[key]
	rp.mu.RUnlock()
	if !exists || spec.Handler == nil {
		return rp.sendErrorReply(ctx, msg.ID, fmt.Sprintf("unknown action %s", key), false)
	}

	args := make(map[string]any)
	switch rawArgs := m["arguments"].(type) {
	case map[string]any:
		args = rawArgs
	case []any:
		for _, item := range rawArgs {
			if am, ok := item.(map[string]any); ok {
				if n, _ := am["name"].(string); n != "" {
					args[n] = am["value"]
				}
			}
		}
	}
	res, err := spec.Handler(ctx, args)
	if err != nil {
		return rp.sendErrorReply(ctx, msg.ID, err.Error(), false)
	}
	return rp.sendReply(ctx, NewReply(msg.ID, "action-response", map[string]any{
		"result": res,
	}))
}

func (rp *Processor) handleAppendToContext(ctx context.Context, msg Message) error {
	m, ok := msg.Data.(map[string]any)
	if !ok {
		return rp.sendErrorReply(ctx, msg.ID, "invalid append-to-context data", false)
	}
	role, _ := m["role"].(string)
	if role == "" {
		role = "user"
	}
	content, _ := m["content"].(string)
	runNow, _ := m["run_immediately"].(bool)

	rp.mu.RLock()
	appender := rp.contextAppender
	rp.mu.RUnlock()
	if appender != nil {
		if err := appender(ctx, role, content, runNow); err != nil {
			return rp.sendErrorReply(ctx, msg.ID, err.Error(), false)
		}
		if runNow {
			return rp.PushFrame(ctx, frames.NewLLMRunFrame(), pipeline.Downstream)
		}
		return nil
	}
	if role == "user" && content != "" {
		return rp.PushFrame(ctx, frames.NewTranscriptionFrame(content, "client", ""), pipeline.Downstream)
	}
	return nil
}

func (rp *Processor) handleClientMessage(ctx context.Context, msg Message) error {
	m, ok := msg.Data.(map[string]any)
	if !ok {
		return rp.sendErrorReply(ctx, msg.ID, "invalid client-message data", false)
	}
	subType, _ := m["t"].(string)
	payload := m["d"]
	rp.mu.RLock()
	handler := rp.onClientMessage
	rp.mu.RUnlock()
	if handler == nil {
		return nil
	}
	res, err := handler(ctx, subType, payload)
	if err != nil {
		return rp.sendErrorReply(ctx, msg.ID, err.Error(), false)
	}
	return rp.sendReply(ctx, NewReply(msg.ID, "server-message", map[string]any{
		"t": subType,
		"d": res,
	}))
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
	mu      sync.Mutex
	seen    map[uint64]struct{}
	botText string
	send    func(Message)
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
		o.mu.Lock()
		o.botText = ""
		o.mu.Unlock()
		o.send(NewMessage("bot-llm-started", nil))
	case *frames.LLMTextFrame:
		o.mu.Lock()
		o.botText += f.Text
		o.mu.Unlock()
		o.send(NewMessage("bot-llm-text", map[string]any{"text": f.Text}))
	case *frames.LLMFullResponseEndFrame:
		o.mu.Lock()
		full := o.botText
		o.botText = ""
		o.mu.Unlock()
		if full != "" {
			o.send(NewMessage("bot-transcription", map[string]any{"text": full}))
		}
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
