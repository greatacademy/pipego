package frames

import "time"

// TTSWordTimestamp records the start and optional end offset of one spoken word
// relative to the start of the current bot speaking turn.
type TTSWordTimestamp struct {
	Word  string
	Start time.Duration
	End   time.Duration
}

// TTSWordTimestampsFrame carries word-level alignment timestamps emitted by a TTS
// service so downstream aggregators can truncate interrupted context to heard words.
type TTSWordTimestampsFrame struct {
	Base
	ContextID string
	Words     []TTSWordTimestamp
}

// NewTTSWordTimestampsFrame creates a TTSWordTimestampsFrame.
func NewTTSWordTimestampsFrame(contextID string, words ...TTSWordTimestamp) *TTSWordTimestampsFrame {
	cp := make([]TTSWordTimestamp, len(words))
	copy(cp, words)
	return &TTSWordTimestampsFrame{
		Base:      NewBase("TTSWordTimestampsFrame", true),
		ContextID: contextID,
		Words:     cp,
	}
}

func (*TTSWordTimestampsFrame) isDataFrame() {}

// UserImageRequestFrame requests capturing the latest video frame for UserID
// and attaching it to the next multimodal LLM user message.
type UserImageRequestFrame struct {
	Base
	UserID   string
	Question string
}

// NewUserImageRequestFrame creates a UserImageRequestFrame.
func NewUserImageRequestFrame(userID, question string) *UserImageRequestFrame {
	return &UserImageRequestFrame{
		Base:     NewBase("UserImageRequestFrame", true),
		UserID:   userID,
		Question: question,
	}
}

func (*UserImageRequestFrame) isControlFrame() {}

// URLImageRawFrame carries a generated image along with its source URL and prompt.
type URLImageRawFrame struct {
	OutputImageRawFrame
	URL    string
	Prompt string
}

// NewURLImageRawFrame creates a URLImageRawFrame.
func NewURLImageRawFrame(url, prompt string, image []byte, width, height int, format string) *URLImageRawFrame {
	return &URLImageRawFrame{
		OutputImageRawFrame: OutputImageRawFrame{
			ImageRawFrame: ImageRawFrame{
				Base:   NewBase("URLImageRawFrame", true),
				Image:  image,
				Width:  width,
				Height: height,
				Format: format,
			},
		},
		URL:    url,
		Prompt: prompt,
	}
}

// VADParamsUpdateFrame dynamically updates VAD thresholds on downstream turn/VAD controllers.
type VADParamsUpdateFrame struct {
	Base
	Confidence *float64
	StartSecs  *float64
	StopSecs   *float64
	MinVolume  *float64
}

// NewVADParamsUpdateFrame creates a VADParamsUpdateFrame updating StopSecs (and optional other fields).
func NewVADParamsUpdateFrame(stopSecs float64) *VADParamsUpdateFrame {
	return &VADParamsUpdateFrame{
		Base:     NewBase("VADParamsUpdateFrame", false),
		StopSecs: &stopSecs,
	}
}

func (*VADParamsUpdateFrame) isControlFrame() {}

// IVRStatus enumerates automated phone-tree navigation states.
type IVRStatus string

const (
	// IVRStatusDetected indicates an automated IVR system was detected.
	IVRStatusDetected IVRStatus = "detected"
	// IVRStatusWait indicates the navigator is waiting for an IVR prompt or hold music to finish.
	IVRStatusWait IVRStatus = "wait"
	// IVRStatusCompleted indicates the IVR goal was reached (or a live human answered).
	IVRStatusCompleted IVRStatus = "completed"
	// IVRStatusStuck indicates the IVR menu could not reach the requested goal.
	IVRStatusStuck IVRStatus = "stuck"
)

// IVRStatusFrame reports IVR navigation state transitions downstream/upstream.
type IVRStatusFrame struct {
	Base
	Status IVRStatus
	Detail string
}

// NewIVRStatusFrame creates an IVRStatusFrame.
func NewIVRStatusFrame(status IVRStatus, detail string) *IVRStatusFrame {
	return &IVRStatusFrame{
		Base:   NewBase("IVRStatusFrame", false),
		Status: status,
		Detail: detail,
	}
}

func (*IVRStatusFrame) isControlFrame() {}

// PerceptionFrame carries paralinguistic user perception cues (tone, vocal effort,
// emotion, classifier decisions) extracted by audio/text classifiers for expressive agents.
type PerceptionFrame struct {
	Base
	Tone       string
	VoiceCue   string
	Emotion    string
	Decision   string
	Confidence float64
	Attributes map[string]any
}

// NewPerceptionFrame creates a PerceptionFrame.
func NewPerceptionFrame(tone, voiceCue, emotion string, confidence float64) *PerceptionFrame {
	return &PerceptionFrame{
		Base:       NewBase("PerceptionFrame", true),
		Tone:       tone,
		VoiceCue:   voiceCue,
		Emotion:    emotion,
		Confidence: confidence,
	}
}

func (*PerceptionFrame) isDataFrame() {}
