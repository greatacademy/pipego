package frames

import (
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
}

// NewBase constructs a Base with a fresh ID, current UTC timestamp, and the
// given interruptibility flag.
func NewBase(interruptible bool) Base {
	return Base{
		id:            nextID.Add(1),
		timestamp:     time.Now().UTC(),
		interruptible: interruptible,
	}
}

// ID returns the frame's unique identifier.
func (b Base) ID() uint64 { return b.id }

// Timestamp returns the frame's creation timestamp in UTC.
func (b Base) Timestamp() time.Time { return b.timestamp }

// Interruptible reports whether the frame may be dropped on interruption.
func (b Base) Interruptible() bool { return b.interruptible }

func (Base) isFrame() {}

// StartFrame signals processors to begin processing.
type StartFrame struct {
	Base
	AudioInSampleRate  int
	AudioOutSampleRate int
	EnableMetrics      bool
}

// NewStartFrame creates a non-interruptible StartFrame.
func NewStartFrame() *StartFrame {
	return &StartFrame{Base: NewBase(false)}
}

func (*StartFrame) isSystemFrame() {}

// InterruptionFrame signals that the current turn was interrupted and
// interruptible queued frames should be dropped.
type InterruptionFrame struct {
	Base
}

// NewInterruptionFrame creates a non-interruptible InterruptionFrame.
func NewInterruptionFrame() *InterruptionFrame {
	return &InterruptionFrame{Base: NewBase(false)}
}

func (*InterruptionFrame) isSystemFrame() {}

// EndFrame requests a graceful pipeline shutdown after all preceding frames drain.
type EndFrame struct {
	Base
}

// NewEndFrame creates a non-interruptible EndFrame.
func NewEndFrame() *EndFrame {
	return &EndFrame{Base: NewBase(false)}
}

func (*EndFrame) isControlFrame() {}

// CancelFrame requests an immediate pipeline abort.
type CancelFrame struct {
	Base
}

// NewCancelFrame creates a non-interruptible CancelFrame.
func NewCancelFrame() *CancelFrame {
	return &CancelFrame{Base: NewBase(false)}
}

func (*CancelFrame) isSystemFrame() {}
