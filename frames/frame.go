package frames

import (
	"fmt"
	"sync/atomic"
	"time"
)

var nextID atomic.Uint64

// Frame is the base interface implemented by every frame flowing through a pipeline.
type Frame interface {
	// ID returns the monotonically increasing identifier assigned to this frame.
	ID() uint64
	// Timestamp returns the creation time of this frame in UTC.
	Timestamp() time.Time
	// Interruptible reports whether this frame may be discarded from internal queues
	// when an interruption occurs.
	Interruptible() bool
	// SetInterruptible overrides the interruptibility flag for this frame instance.
	SetInterruptible(interruptible bool)
	// Name returns a human-readable identifier for logging and observability.
	Name() string
	isFrame()
}

// SystemFrame is a marker interface for high-priority frames that bypass normal
// data/control queues (for example, StartFrame, CancelFrame, InterruptionFrame).
type SystemFrame interface {
	Frame
	isSystemFrame()
}

// DataFrame is a marker interface for payload frames such as audio, video, and text.
type DataFrame interface {
	Frame
	isDataFrame()
}

// ControlFrame is a marker interface for ordered lifecycle and configuration frames.
type ControlFrame interface {
	Frame
	isControlFrame()
}

// Base holds metadata common to every frame.
type Base struct {
	id            uint64
	timestamp     time.Time
	interruptible bool
	name          string
	// PTS is an optional presentation timestamp in nanoseconds.
	PTS int64
	// Metadata carries optional user-defined key/value attributes.
	Metadata map[string]any
}

// NewBase constructs a Base with a fresh ID, current UTC timestamp, name, and
// default interruptibility flag.
func NewBase(name string, interruptible bool) Base {
	id := nextID.Add(1)
	return Base{
		id:            id,
		timestamp:     time.Now().UTC(),
		interruptible: interruptible,
		name:          fmt.Sprintf("%s#%d", name, id),
	}
}

// ID returns the frame's unique identifier.
func (b *Base) ID() uint64 { return b.id }

// Timestamp returns the frame's creation timestamp in UTC.
func (b *Base) Timestamp() time.Time { return b.timestamp }

// Interruptible reports whether the frame may be dropped on interruption.
func (b *Base) Interruptible() bool { return b.interruptible }

// SetInterruptible overrides whether this frame may be dropped on interruption.
func (b *Base) SetInterruptible(interruptible bool) { b.interruptible = interruptible }

// Name returns the frame's human-readable identifier.
func (b *Base) Name() string { return b.name }

func (*Base) isFrame() {}

// StartFrame signals processors to begin processing.
type StartFrame struct {
	Base
	AudioInSampleRate  int
	AudioOutSampleRate int
	EnableMetrics      bool
	EnableUsageMetrics bool
	AllowInterruptions bool
}

// NewStartFrame creates a non-interruptible StartFrame with sensible defaults.
func NewStartFrame() *StartFrame {
	return &StartFrame{
		Base:               NewBase("StartFrame", false),
		AudioInSampleRate:  16000,
		AudioOutSampleRate: 24000,
		AllowInterruptions: true,
	}
}

func (*StartFrame) isSystemFrame() {}

// InterruptionFrame signals that the current turn was interrupted and
// interruptible queued frames should be dropped.
type InterruptionFrame struct {
	Base
}

// NewInterruptionFrame creates a non-interruptible InterruptionFrame.
func NewInterruptionFrame() *InterruptionFrame {
	return &InterruptionFrame{Base: NewBase("InterruptionFrame", false)}
}

func (*InterruptionFrame) isSystemFrame() {}

// CancelFrame requests an immediate pipeline abort.
type CancelFrame struct {
	Base
	Reason string
}

// NewCancelFrame creates a non-interruptible CancelFrame.
func NewCancelFrame(reason string) *CancelFrame {
	return &CancelFrame{
		Base:   NewBase("CancelFrame", false),
		Reason: reason,
	}
}

func (*CancelFrame) isSystemFrame() {}

// ErrorFrame reports an error upstream in the pipeline.
type ErrorFrame struct {
	Base
	Message   string
	Err       error
	Fatal     bool
	Processor string
}

// NewErrorFrame creates a non-interruptible ErrorFrame.
func NewErrorFrame(message string, err error, fatal bool) *ErrorFrame {
	return &ErrorFrame{
		Base:    NewBase("ErrorFrame", false),
		Message: message,
		Err:     err,
		Fatal:   fatal,
	}
}

func (*ErrorFrame) isSystemFrame() {}

// UserStartedSpeakingFrame signals that the user began speaking.
type UserStartedSpeakingFrame struct {
	Base
	Emulated bool
}

// NewUserStartedSpeakingFrame creates a UserStartedSpeakingFrame.
func NewUserStartedSpeakingFrame() *UserStartedSpeakingFrame {
	return &UserStartedSpeakingFrame{Base: NewBase("UserStartedSpeakingFrame", false)}
}

func (*UserStartedSpeakingFrame) isSystemFrame() {}

// UserStoppedSpeakingFrame signals that the user stopped speaking.
type UserStoppedSpeakingFrame struct {
	Base
	Emulated bool
}

// NewUserStoppedSpeakingFrame creates a UserStoppedSpeakingFrame.
func NewUserStoppedSpeakingFrame() *UserStoppedSpeakingFrame {
	return &UserStoppedSpeakingFrame{Base: NewBase("UserStoppedSpeakingFrame", false)}
}

func (*UserStoppedSpeakingFrame) isSystemFrame() {}

// BotStartedSpeakingFrame signals that the bot began outputting audio.
type BotStartedSpeakingFrame struct {
	Base
}

// NewBotStartedSpeakingFrame creates a BotStartedSpeakingFrame.
func NewBotStartedSpeakingFrame() *BotStartedSpeakingFrame {
	return &BotStartedSpeakingFrame{Base: NewBase("BotStartedSpeakingFrame", false)}
}

func (*BotStartedSpeakingFrame) isSystemFrame() {}

// BotStoppedSpeakingFrame signals that the bot finished outputting audio.
type BotStoppedSpeakingFrame struct {
	Base
}

// NewBotStoppedSpeakingFrame creates a BotStoppedSpeakingFrame.
func NewBotStoppedSpeakingFrame() *BotStoppedSpeakingFrame {
	return &BotStoppedSpeakingFrame{Base: NewBase("BotStoppedSpeakingFrame", false)}
}

func (*BotStoppedSpeakingFrame) isSystemFrame() {}

// MetricsKind identifies the category of a metric measurement.
type MetricsKind string

const (
	// MetricsKindTTFB records time-to-first-byte latency in seconds.
	MetricsKindTTFB MetricsKind = "ttfb"
	// MetricsKindProcessing records processing duration in seconds.
	MetricsKindProcessing MetricsKind = "processing"
	// MetricsKindLLMUsage records LLM token counts.
	MetricsKindLLMUsage MetricsKind = "llm_usage"
	// MetricsKindTTSUsage records TTS character counts.
	MetricsKindTTSUsage MetricsKind = "tts_usage"
)

// MetricsData carries a single metric sample emitted by a processor.
type MetricsData struct {
	Kind       MetricsKind
	Processor  string
	Model      string
	Value      float64
	PromptTok  int
	ComplTok   int
	Characters int
}

// MetricsFrame carries one or more metric samples through the pipeline.
type MetricsFrame struct {
	Base
	Data []MetricsData
}

// NewMetricsFrame creates a MetricsFrame.
func NewMetricsFrame(data ...MetricsData) *MetricsFrame {
	return &MetricsFrame{
		Base: NewBase("MetricsFrame", false),
		Data: data,
	}
}

func (*MetricsFrame) isSystemFrame() {}

// TransportMessageUrgentFrame delivers a high-priority transport-level message.
type TransportMessageUrgentFrame struct {
	Base
	Message any
}

// NewTransportMessageUrgentFrame creates a TransportMessageUrgentFrame.
func NewTransportMessageUrgentFrame(message any) *TransportMessageUrgentFrame {
	return &TransportMessageUrgentFrame{
		Base:    NewBase("TransportMessageUrgentFrame", false),
		Message: message,
	}
}

func (*TransportMessageUrgentFrame) isSystemFrame() {}

// OutputTransportMessageUrgentFrame is an alias for TransportMessageUrgentFrame
// for callers following Pipecat's output-urgent naming convention.
type OutputTransportMessageUrgentFrame = TransportMessageUrgentFrame

// NewOutputTransportMessageUrgentFrame creates an OutputTransportMessageUrgentFrame.
func NewOutputTransportMessageUrgentFrame(message any) *OutputTransportMessageUrgentFrame {
	return NewTransportMessageUrgentFrame(message)
}

// InputDTMFFrame represents a DTMF keypad digit received from a caller.
type InputDTMFFrame struct {
	Base
	Digit string
}

// NewInputDTMFFrame creates an InputDTMFFrame.
func NewInputDTMFFrame(digit string) *InputDTMFFrame {
	return &InputDTMFFrame{
		Base:  NewBase("InputDTMFFrame", false),
		Digit: digit,
	}
}

func (*InputDTMFFrame) isSystemFrame() {}
