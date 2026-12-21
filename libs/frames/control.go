package frames

// EndFrame requests a graceful pipeline shutdown after all preceding frames drain.
type EndFrame struct {
	Base
	Reason string
}

// NewEndFrame creates a non-interruptible EndFrame.
func NewEndFrame() *EndFrame {
	return &EndFrame{Base: NewBase("EndFrame", false)}
}

func (*EndFrame) isControlFrame() {}

// StopFrame stops processors without closing underlying transport connections.
type StopFrame struct {
	Base
}

// NewStopFrame creates a non-interruptible StopFrame.
func NewStopFrame() *StopFrame {
	return &StopFrame{Base: NewBase("StopFrame", false)}
}

func (*StopFrame) isControlFrame() {}

// HeartbeatFrame is sent periodically through a pipeline to verify liveness.
type HeartbeatFrame struct {
	Base
	Seq uint64
}

// NewHeartbeatFrame creates a non-interruptible HeartbeatFrame.
func NewHeartbeatFrame(seq uint64) *HeartbeatFrame {
	return &HeartbeatFrame{
		Base: NewBase("HeartbeatFrame", false),
		Seq:  seq,
	}
}

func (*HeartbeatFrame) isControlFrame() {}

// LLMFullResponseStartFrame marks the beginning of an LLM generation turn.
type LLMFullResponseStartFrame struct {
	Base
	SkipTTS bool
}

// NewLLMFullResponseStartFrame creates an LLMFullResponseStartFrame.
func NewLLMFullResponseStartFrame() *LLMFullResponseStartFrame {
	return &LLMFullResponseStartFrame{Base: NewBase("LLMFullResponseStartFrame", true)}
}

func (*LLMFullResponseStartFrame) isControlFrame() {}

// LLMFullResponseEndFrame marks the completion of an LLM generation turn.
type LLMFullResponseEndFrame struct {
	Base
	SkipTTS bool
}

// NewLLMFullResponseEndFrame creates an LLMFullResponseEndFrame.
func NewLLMFullResponseEndFrame() *LLMFullResponseEndFrame {
	return &LLMFullResponseEndFrame{Base: NewBase("LLMFullResponseEndFrame", true)}
}

func (*LLMFullResponseEndFrame) isControlFrame() {}

// LLMRunFrame triggers an LLM generation pass using the current context.
type LLMRunFrame struct {
	Base
}

// NewLLMRunFrame creates an LLMRunFrame.
func NewLLMRunFrame() *LLMRunFrame {
	return &LLMRunFrame{Base: NewBase("LLMRunFrame", true)}
}

func (*LLMRunFrame) isControlFrame() {}

// TTSStartedFrame marks the beginning of a TTS audio synthesis segment.
type TTSStartedFrame struct {
	Base
	ContextID string
}

// NewTTSStartedFrame creates a TTSStartedFrame.
func NewTTSStartedFrame(contextID string) *TTSStartedFrame {
	return &TTSStartedFrame{
		Base:      NewBase("TTSStartedFrame", true),
		ContextID: contextID,
	}
}

func (*TTSStartedFrame) isControlFrame() {}

// TTSStoppedFrame marks the end of a TTS audio synthesis segment.
type TTSStoppedFrame struct {
	Base
	ContextID string
}

// NewTTSStoppedFrame creates a TTSStoppedFrame.
func NewTTSStoppedFrame(contextID string) *TTSStoppedFrame {
	return &TTSStoppedFrame{
		Base:      NewBase("TTSStoppedFrame", true),
		ContextID: contextID,
	}
}

func (*TTSStoppedFrame) isControlFrame() {}

// FunctionCallInProgressFrame notifies the pipeline that an LLM tool call started.
type FunctionCallInProgressFrame struct {
	Base
	FunctionName string
	ToolCallID   string
	Arguments    map[string]any
}

// NewFunctionCallInProgressFrame creates a FunctionCallInProgressFrame.
func NewFunctionCallInProgressFrame(name, toolCallID string, args map[string]any) *FunctionCallInProgressFrame {
	return &FunctionCallInProgressFrame{
		Base:         NewBase("FunctionCallInProgressFrame", false),
		FunctionName: name,
		ToolCallID:   toolCallID,
		Arguments:    args,
	}
}

func (*FunctionCallInProgressFrame) isControlFrame() {}

// FunctionCallResultFrame carries the result of an executed LLM tool call.
type FunctionCallResultFrame struct {
	Base
	FunctionName string
	ToolCallID   string
	Arguments    map[string]any
	Result       any
	RunLLM       bool
}

// NewFunctionCallResultFrame creates a FunctionCallResultFrame.
func NewFunctionCallResultFrame(name, toolCallID string, args map[string]any, result any, runLLM bool) *FunctionCallResultFrame {
	return &FunctionCallResultFrame{
		Base:         NewBase("FunctionCallResultFrame", false),
		FunctionName: name,
		ToolCallID:   toolCallID,
		Arguments:    args,
		Result:       result,
		RunLLM:       runLLM,
	}
}

func (*FunctionCallResultFrame) isControlFrame() {}

// UpdateSettingsFrame updates runtime settings on a downstream service.
type UpdateSettingsFrame struct {
	Base
	Target   string
	Settings map[string]any
}

// NewUpdateSettingsFrame creates an UpdateSettingsFrame.
func NewUpdateSettingsFrame(target string, settings map[string]any) *UpdateSettingsFrame {
	return &UpdateSettingsFrame{
		Base:     NewBase("UpdateSettingsFrame", false),
		Target:   target,
		Settings: settings,
	}
}

func (*UpdateSettingsFrame) isControlFrame() {}
