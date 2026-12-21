package frames

import "time"

// AudioRawFrame holds raw signed 16-bit little-endian PCM audio samples.
type AudioRawFrame struct {
	Base
	Audio       []byte
	SampleRate  int
	NumChannels int
	// release is an optional callback to return Audio to an AudioPool.
	release func([]byte)
}

// NewAudioRawFrame creates an AudioRawFrame.
func NewAudioRawFrame(audio []byte, sampleRate, numChannels int) *AudioRawFrame {
	return &AudioRawFrame{
		Base:        NewBase("AudioRawFrame", true),
		Audio:       audio,
		SampleRate:  sampleRate,
		NumChannels: numChannels,
	}
}

func (*AudioRawFrame) isDataFrame() {}

// NumFrames returns the number of PCM sample frames (2 bytes per int16 sample per channel).
func (f *AudioRawFrame) NumFrames() int {
	if f.NumChannels <= 0 {
		return 0
	}
	return len(f.Audio) / (2 * f.NumChannels)
}

// Duration returns the playback duration of the PCM audio payload.
func (f *AudioRawFrame) Duration() time.Duration {
	if f.SampleRate <= 0 || f.NumChannels <= 0 {
		return 0
	}
	return time.Duration(f.NumFrames()) * time.Second / time.Duration(f.SampleRate)
}

// Release returns the underlying audio buffer to its pool, if it was pooled.
func (f *AudioRawFrame) Release() {
	if f.release != nil && f.Audio != nil {
		buf := f.Audio
		f.Audio = nil
		f.release(buf)
	}
}

// InputAudioRawFrame carries PCM audio captured from a user/transport input.
type InputAudioRawFrame struct {
	AudioRawFrame
}

// NewInputAudioRawFrame creates an InputAudioRawFrame.
func NewInputAudioRawFrame(audio []byte, sampleRate, numChannels int) *InputAudioRawFrame {
	return &InputAudioRawFrame{
		AudioRawFrame: AudioRawFrame{
			Base:        NewBase("InputAudioRawFrame", true),
			Audio:       audio,
			SampleRate:  sampleRate,
			NumChannels: numChannels,
		},
	}
}

// OutputAudioRawFrame carries PCM audio destined for transport output.
type OutputAudioRawFrame struct {
	AudioRawFrame
	Destination string
}

// NewOutputAudioRawFrame creates an OutputAudioRawFrame.
func NewOutputAudioRawFrame(audio []byte, sampleRate, numChannels int) *OutputAudioRawFrame {
	return &OutputAudioRawFrame{
		AudioRawFrame: AudioRawFrame{
			Base:        NewBase("OutputAudioRawFrame", true),
			Audio:       audio,
			SampleRate:  sampleRate,
			NumChannels: numChannels,
		},
	}
}

// TTSAudioRawFrame carries synthesized PCM audio emitted by a TTS service.
type TTSAudioRawFrame struct {
	OutputAudioRawFrame
	ContextID string
}

// NewTTSAudioRawFrame creates a TTSAudioRawFrame.
func NewTTSAudioRawFrame(audio []byte, sampleRate, numChannels int) *TTSAudioRawFrame {
	return &TTSAudioRawFrame{
		OutputAudioRawFrame: OutputAudioRawFrame{
			AudioRawFrame: AudioRawFrame{
				Base:        NewBase("TTSAudioRawFrame", true),
				Audio:       audio,
				SampleRate:  sampleRate,
				NumChannels: numChannels,
			},
		},
	}
}

// TextFrame carries a chunk of text.
type TextFrame struct {
	Base
	Text                  string
	SkipTTS               bool
	IncludesInterFrameSpc bool
}

// NewTextFrame creates a TextFrame.
func NewTextFrame(text string) *TextFrame {
	return &TextFrame{
		Base: NewBase("TextFrame", true),
		Text: text,
	}
}

func (*TextFrame) isDataFrame() {}

// TranscriptionFrame carries a finalized STT transcript.
type TranscriptionFrame struct {
	Base
	Text     string
	UserID   string
	Language string
}

// NewTranscriptionFrame creates a TranscriptionFrame.
func NewTranscriptionFrame(text, userID, language string) *TranscriptionFrame {
	return &TranscriptionFrame{
		Base:     NewBase("TranscriptionFrame", true),
		Text:     text,
		UserID:   userID,
		Language: language,
	}
}

func (*TranscriptionFrame) isDataFrame() {}

// InterimTranscriptionFrame carries a partial, non-final STT hypothesis.
type InterimTranscriptionFrame struct {
	Base
	Text     string
	UserID   string
	Language string
}

// NewInterimTranscriptionFrame creates an InterimTranscriptionFrame.
func NewInterimTranscriptionFrame(text, userID, language string) *InterimTranscriptionFrame {
	return &InterimTranscriptionFrame{
		Base:     NewBase("InterimTranscriptionFrame", true),
		Text:     text,
		UserID:   userID,
		Language: language,
	}
}

func (*InterimTranscriptionFrame) isDataFrame() {}

// LLMTextFrame carries a streamed text token emitted by an LLM.
type LLMTextFrame struct {
	TextFrame
}

// NewLLMTextFrame creates an LLMTextFrame.
func NewLLMTextFrame(text string) *LLMTextFrame {
	return &LLMTextFrame{
		TextFrame: TextFrame{
			Base: NewBase("LLMTextFrame", true),
			Text: text,
		},
	}
}

// TTSTextFrame carries text spoken by a TTS service.
type TTSTextFrame struct {
	TextFrame
	ContextID string
}

// NewTTSTextFrame creates a TTSTextFrame.
func NewTTSTextFrame(text string) *TTSTextFrame {
	return &TTSTextFrame{
		TextFrame: TextFrame{
			Base: NewBase("TTSTextFrame", true),
			Text: text,
		},
	}
}

// TTSSpeakFrame instructs a TTS service to speak the given text immediately.
type TTSSpeakFrame struct {
	Base
	Text string
}

// NewTTSSpeakFrame creates a TTSSpeakFrame.
func NewTTSSpeakFrame(text string) *TTSSpeakFrame {
	return &TTSSpeakFrame{
		Base: NewBase("TTSSpeakFrame", true),
		Text: text,
	}
}

func (*TTSSpeakFrame) isDataFrame() {}

// ImageRawFrame carries raw encoded or pixel image bytes.
type ImageRawFrame struct {
	Base
	Image  []byte
	Width  int
	Height int
	Format string
}

// NewImageRawFrame creates an ImageRawFrame.
func NewImageRawFrame(image []byte, width, height int, format string) *ImageRawFrame {
	return &ImageRawFrame{
		Base:   NewBase("ImageRawFrame", true),
		Image:  image,
		Width:  width,
		Height: height,
		Format: format,
	}
}

func (*ImageRawFrame) isDataFrame() {}

// InputImageRawFrame carries an image captured from a user/transport input.
type InputImageRawFrame struct {
	ImageRawFrame
}

// NewInputImageRawFrame creates an InputImageRawFrame.
func NewInputImageRawFrame(image []byte, width, height int, format string) *InputImageRawFrame {
	return &InputImageRawFrame{
		ImageRawFrame: ImageRawFrame{
			Base:   NewBase("InputImageRawFrame", true),
			Image:  image,
			Width:  width,
			Height: height,
			Format: format,
		},
	}
}

// OutputImageRawFrame carries an image destined for transport output.
type OutputImageRawFrame struct {
	ImageRawFrame
	Destination string
}

// NewOutputImageRawFrame creates an OutputImageRawFrame.
func NewOutputImageRawFrame(image []byte, width, height int, format string) *OutputImageRawFrame {
	return &OutputImageRawFrame{
		ImageRawFrame: ImageRawFrame{
			Base:   NewBase("OutputImageRawFrame", true),
			Image:  image,
			Width:  width,
			Height: height,
			Format: format,
		},
	}
}

// SpriteFrame carries an animated sequence of OutputImageRawFrames.
type SpriteFrame struct {
	Base
	Images []*OutputImageRawFrame
}

// NewSpriteFrame creates a SpriteFrame.
func NewSpriteFrame(images []*OutputImageRawFrame) *SpriteFrame {
	return &SpriteFrame{
		Base:   NewBase("SpriteFrame", true),
		Images: images,
	}
}

func (*SpriteFrame) isDataFrame() {}

// LLMThoughtFrame carries a streamed reasoning/thinking token emitted by a reasoning LLM.
type LLMThoughtFrame struct {
	TextFrame
}

// NewLLMThoughtFrame creates an LLMThoughtFrame.
func NewLLMThoughtFrame(text string) *LLMThoughtFrame {
	return &LLMThoughtFrame{
		TextFrame: TextFrame{
			Base:    NewBase("LLMThoughtFrame", true),
			Text:    text,
			SkipTTS: true,
		},
	}
}

// DTMFOutputFrame instructs a transport to emit a DTMF tone.
type DTMFOutputFrame struct {
	Base
	Digit string
}

// NewDTMFOutputFrame creates a DTMFOutputFrame.
func NewDTMFOutputFrame(digit string) *DTMFOutputFrame {
	return &DTMFOutputFrame{
		Base:  NewBase("DTMFOutputFrame", true),
		Digit: digit,
	}
}

func (*DTMFOutputFrame) isDataFrame() {}

// TransportMessageFrame carries an ordered application message for a transport.
type TransportMessageFrame struct {
	Base
	Message any
}

// NewTransportMessageFrame creates a TransportMessageFrame.
func NewTransportMessageFrame(message any) *TransportMessageFrame {
	return &TransportMessageFrame{
		Base:    NewBase("TransportMessageFrame", true),
		Message: message,
	}
}

func (*TransportMessageFrame) isDataFrame() {}
