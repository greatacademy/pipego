package llm

import (
	"context"
	"encoding/base64"
	"strings"
	"sync"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

// PlayedDurationSource reports how much bot audio has actually been played to the
// user during the active speaking turn (implemented by *pipeline.BaseOutputTransport).
type PlayedDurationSource interface {
	PlayedDuration() time.Duration
}

// AudioContextManager tracks cumulative audio duration and word-level timestamps
// across multi-sentence TTS chunks in a single assistant turn so interruptions
// truncate conversation history strictly to the words actually heard by the user.
type AudioContextManager struct {
	mu          sync.Mutex
	audioOffset time.Duration
	tracker     *WordTimestampTracker
}

// NewAudioContextManager creates an AudioContextManager.
func NewAudioContextManager() *AudioContextManager {
	return &AudioContextManager{tracker: NewWordTimestampTracker()}
}

// Reset clears accumulated offsets and word timestamps at the start of a new turn.
func (m *AudioContextManager) Reset() {
	m.mu.Lock()
	m.audioOffset = 0
	m.tracker.Reset()
	m.mu.Unlock()
}

// RecordWordTimestamps appends word timestamps relative to the current sentence offset.
func (m *AudioContextManager) RecordWordTimestamps(words []frames.TTSWordTimestamp) {
	m.mu.Lock()
	base := m.audioOffset
	m.mu.Unlock()

	converted := make([]WordTimestamp, 0, len(words))
	for _, w := range words {
		converted = append(converted, WordTimestamp{
			Word:  w.Word,
			Start: base + w.Start,
		})
	}
	m.tracker.Add(converted...)
}

// AdvanceAudioDuration advances the cumulative sentence offset when raw TTS audio arrives.
func (m *AudioContextManager) AdvanceAudioDuration(d time.Duration) {
	if d <= 0 {
		return
	}
	m.mu.Lock()
	m.audioOffset += d
	m.mu.Unlock()
}

// HasTimestamps reports whether any word timestamps were recorded in the active turn.
func (m *AudioContextManager) HasTimestamps() bool {
	return m.tracker.Count() > 0
}

// SpokenUntil returns the space-joined words whose start offset is <= played.
func (m *AudioContextManager) SpokenUntil(played time.Duration) string {
	return m.tracker.SpokenUntil(played)
}

// UserAggregatorOption configures a UserAggregator.
type UserAggregatorOption func(*UserAggregator)

// WithAutoAttachImages instructs UserAggregator to attach the latest inbound video
// frame automatically to every user turn (vision-enabled continuous mode).
func WithAutoAttachImages(enabled bool) UserAggregatorOption {
	return func(ua *UserAggregator) { ua.autoAttachImage = enabled }
}

// UserAggregator collects TranscriptionFrames (and optional InputImageRawFrames /
// UserImageRequestFrames) during a user's turn, appends a RoleUser message to Context
// on UserStoppedSpeakingFrame, and emits a ContextFrame downstream to trigger the LLM.
type UserAggregator struct {
	*pipeline.BaseProcessor

	ctx             *Context
	autoAttachImage bool

	mu               sync.Mutex
	speaking         bool
	wantNextImage    bool
	latestImage      *frames.InputImageRawFrame
	pendingImages    []ContentPart
	buf              strings.Builder
	latestPerception *frames.PerceptionFrame
}

// NewUserAggregator creates a UserAggregator bound to llmCtx.
func NewUserAggregator(llmCtx *Context, opts ...UserAggregatorOption) *UserAggregator {
	ua := &UserAggregator{ctx: llmCtx}
	for _, opt := range opts {
		if opt != nil {
			opt(ua)
		}
	}
	ua.BaseProcessor = pipeline.NewBaseProcessor("LLMUserAggregator", ua.handleFrame)
	return ua
}

func (ua *UserAggregator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return ua.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		ua.mu.Lock()
		ua.speaking = true
		ua.mu.Unlock()

	case *frames.InputImageRawFrame:
		ua.mu.Lock()
		cpImg := *f
		ua.latestImage = &cpImg
		if ua.wantNextImage {
			ua.pendingImages = append(ua.pendingImages, imageFrameToPart(f))
			ua.wantNextImage = false
		}
		ua.mu.Unlock()

	case *frames.UserImageRequestFrame:
		ua.mu.Lock()
		if ua.latestImage != nil {
			ua.pendingImages = append(ua.pendingImages, imageFrameToPart(ua.latestImage))
		} else {
			ua.wantNextImage = true
		}
		if f.Question != "" {
			if ua.buf.Len() > 0 {
				ua.buf.WriteByte(' ')
			}
			ua.buf.WriteString(strings.TrimSpace(f.Question))
		}
		speaking := ua.speaking
		hasImg := len(ua.pendingImages) > 0
		ua.mu.Unlock()
		if !speaking && hasImg && f.Question != "" {
			if err := ua.flush(ctx); err != nil {
				return err
			}
		}

	case *frames.PerceptionFrame:
		ua.mu.Lock()
		cpP := *f
		ua.latestPerception = &cpP
		ua.mu.Unlock()

	case *frames.TranscriptionFrame:
		ua.mu.Lock()
		if ua.buf.Len() > 0 {
			ua.buf.WriteByte(' ')
		}
		ua.buf.WriteString(strings.TrimSpace(f.Text))
		speaking := ua.speaking
		ua.mu.Unlock()
		if !speaking {
			if err := ua.flush(ctx); err != nil {
				return err
			}
		}

	case *frames.UserStoppedSpeakingFrame:
		ua.mu.Lock()
		ua.speaking = false
		ua.mu.Unlock()
		if err := ua.flush(ctx); err != nil {
			return err
		}

	case *frames.LLMRunFrame:
		return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)

	case *frames.FunctionCallResultFrame:
		ua.ctx.AddMessage(Message{
			Role:       RoleTool,
			ToolCallID: f.ToolCallID,
			ToolName:   f.FunctionName,
			Content:    FormatToolResult(f.Result),
		})
		if f.RunLLM {
			return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)
		}
	}

	return ua.PushFrame(ctx, frame, dir)
}

func imageFrameToPart(img *frames.InputImageRawFrame) ContentPart {
	mime := "image/jpeg"
	switch strings.ToLower(img.Format) {
	case "png", "image/png":
		mime = "image/png"
	case "webp", "image/webp":
		mime = "image/webp"
	case "vp8", "h264":
		mime = "video/" + strings.ToLower(img.Format)
	}
	return ContentPart{
		Type:     "image_base64",
		MIMEType: mime,
		Data:     base64.StdEncoding.EncodeToString(img.Image),
	}
}

func (ua *UserAggregator) flush(ctx context.Context) error {
	ua.mu.Lock()
	text := strings.TrimSpace(ua.buf.String())
	ua.buf.Reset()
	parts := append([]ContentPart(nil), ua.pendingImages...)
	ua.pendingImages = ua.pendingImages[:0]
	if len(parts) == 0 && ua.autoAttachImage && ua.latestImage != nil && text != "" {
		parts = append(parts, imageFrameToPart(ua.latestImage))
	}
	ua.mu.Unlock()

	if text == "" && len(parts) == 0 {
		return nil
	}
	msg := Message{Role: RoleUser, Content: text}
	if len(parts) > 0 {
		if text != "" {
			parts = append([]ContentPart{{Type: "text", Text: text}}, parts...)
		}
		msg.Parts = parts
	}
	ua.ctx.AddMessage(msg)
	return ua.PushFrame(ctx, NewContextFrame(ua.ctx), pipeline.Downstream)
}

// AssistantAggregatorOption configures an AssistantAggregator.
type AssistantAggregatorOption func(*AssistantAggregator)

// WithPlayedDurationSource connects AssistantAggregator to a transport output clock
// (e.g. *pipeline.BaseOutputTransport) so interruptions truncate committed assistant
// text strictly to the words actually heard before barge-in.
func WithPlayedDurationSource(src PlayedDurationSource) AssistantAggregatorOption {
	return func(aa *AssistantAggregator) { aa.playedSrc = src }
}

// AssistantAggregator records streamed LLMTextFrames into Context as a RoleAssistant
// message when LLMFullResponseEndFrame arrives, or truncates to actually heard words
// via AudioContextManager + PlayedDurationSource when an InterruptionFrame occurs.
type AssistantAggregator struct {
	*pipeline.BaseProcessor

	ctx       *Context
	playedSrc PlayedDurationSource
	audioMgr  *AudioContextManager

	mu            sync.Mutex
	buf           strings.Builder
	responseEnded bool
	committed     bool
}

// NewAssistantAggregator creates an AssistantAggregator bound to llmCtx.
func NewAssistantAggregator(llmCtx *Context, opts ...AssistantAggregatorOption) *AssistantAggregator {
	aa := &AssistantAggregator{
		ctx:      llmCtx,
		audioMgr: NewAudioContextManager(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(aa)
		}
	}
	aa.BaseProcessor = pipeline.NewBaseProcessor("LLMAssistantAggregator", aa.handleFrame)
	return aa
}

// AudioContext returns the underlying AudioContextManager tracking word timestamps.
func (aa *AssistantAggregator) AudioContext() *AudioContextManager {
	return aa.audioMgr
}

func (aa *AssistantAggregator) handleFrame(ctx context.Context, frame frames.Frame, dir pipeline.Direction) error {
	if dir != pipeline.Downstream {
		return aa.PushFrame(ctx, frame, dir)
	}

	switch f := frame.(type) {
	case *frames.LLMFullResponseStartFrame:
		aa.mu.Lock()
		aa.buf.Reset()
		aa.responseEnded = false
		aa.committed = false
		aa.mu.Unlock()
		aa.audioMgr.Reset()

	case *frames.LLMTextFrame:
		aa.mu.Lock()
		aa.buf.WriteString(f.Text)
		aa.mu.Unlock()

	case *frames.TTSWordTimestampsFrame:
		aa.audioMgr.RecordWordTimestamps(f.Words)

	case *frames.TTSAudioRawFrame:
		aa.audioMgr.AdvanceAudioDuration(f.Duration())

	case *frames.LLMFullResponseEndFrame:
		aa.mu.Lock()
		hasPlayClock := aa.playedSrc != nil
		aa.responseEnded = true
		aa.mu.Unlock()
		if !hasPlayClock {
			aa.commitFull()
		}

	case *frames.BotStoppedSpeakingFrame:
		aa.mu.Lock()
		ended := aa.responseEnded
		already := aa.committed
		aa.mu.Unlock()
		if ended && !already {
			aa.commitFull()
		}

	case *frames.InterruptionFrame:
		aa.commitInterrupted()
	}

	return aa.PushFrame(ctx, frame, dir)
}

func (aa *AssistantAggregator) commitFull() {
	aa.mu.Lock()
	if aa.committed {
		aa.mu.Unlock()
		return
	}
	text := strings.TrimSpace(aa.buf.String())
	aa.buf.Reset()
	aa.committed = true
	aa.mu.Unlock()
	if text != "" {
		aa.ctx.AddMessage(Message{Role: RoleAssistant, Content: text})
	}
}

func (aa *AssistantAggregator) commitInterrupted() {
	aa.mu.Lock()
	if aa.committed {
		aa.mu.Unlock()
		return
	}
	fullText := strings.TrimSpace(aa.buf.String())
	aa.buf.Reset()
	aa.committed = true
	src := aa.playedSrc
	aa.mu.Unlock()

	if fullText == "" {
		return
	}
	if src != nil && aa.audioMgr.HasTimestamps() {
		spoken := strings.TrimSpace(aa.audioMgr.SpokenUntil(src.PlayedDuration()))
		if spoken != "" {
			aa.ctx.AddMessage(Message{Role: RoleAssistant, Content: spoken})
		}
		return
	}
	aa.ctx.AddMessage(Message{Role: RoleAssistant, Content: fullText})
}

// AggregatorPair bundles matching User and Assistant aggregators for a shared Context.
type AggregatorPair struct {
	User      *UserAggregator
	Assistant *AssistantAggregator
}

// NewAggregatorPair creates a paired UserAggregator and AssistantAggregator for ctx.
func NewAggregatorPair(ctx *Context) AggregatorPair {
	return AggregatorPair{
		User:      NewUserAggregator(ctx),
		Assistant: NewAssistantAggregator(ctx),
	}
}
