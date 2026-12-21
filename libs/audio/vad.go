package audio

import (
	"context"
	"math"
)

// VADState represents the voice activity detection state machine.
type VADState int

const (
	// VADStateQuiet indicates silence.
	VADStateQuiet VADState = iota
	// VADStateStarting indicates speech onset below the confirmation window.
	VADStateStarting
	// VADStateSpeaking indicates confirmed active speech.
	VADStateSpeaking
	// VADStateStopping indicates silence onset below the stop confirmation window.
	VADStateStopping
)

// VADParams configures speech detection thresholds and hysteresis windows.
type VADParams struct {
	Confidence float64
	StartSecs  float64
	StopSecs   float64
	MinVolume  float64
}

// DefaultVADParams returns standard Pipecat-compatible VAD thresholds.
func DefaultVADParams() VADParams {
	return VADParams{
		Confidence: 0.7,
		StartSecs:  0.2,
		StopSecs:   0.8,
		MinVolume:  0.01,
	}
}

// VADAnalyzer computes speech probability in [0, 1] for a PCM16 audio chunk.
type VADAnalyzer interface {
	VoiceConfidence(ctx context.Context, pcm []byte, sampleRate int) (float64, error)
}

// EnergyVAD is a lightweight pure-Go RMS energy-based VADAnalyzer useful for
// testing or ultra-low-resource environments when Silero VAD is not configured.
type EnergyVAD struct {
	Threshold float64
}

// VoiceConfidence maps RMS volume to a smooth [0, 1] confidence score.
func (e EnergyVAD) VoiceConfidence(_ context.Context, pcm []byte, _ int) (float64, error) {
	thresh := e.Threshold
	if thresh <= 0 {
		thresh = 0.02
	}
	vol := RMSVolume(pcm)
	if vol <= 0 {
		return 0, nil
	}
	return math.Min(1.0, vol/(thresh*2)), nil
}

// VADController applies start/stop hysteresis to raw VADAnalyzer confidence scores.
type VADController struct {
	analyzer VADAnalyzer
	params   VADParams
	state    VADState
	elapsed  float64
}

// NewVADController creates a VADController wrapping analyzer.
func NewVADController(analyzer VADAnalyzer, params VADParams) *VADController {
	return &VADController{
		analyzer: analyzer,
		params:   params,
		state:    VADStateQuiet,
	}
}

// State returns the current VADState.
func (c *VADController) State() VADState { return c.state }

// Reset restores the controller to VADStateQuiet.
func (c *VADController) Reset() {
	c.state = VADStateQuiet
	c.elapsed = 0
}

// Analyze feeds a mono PCM16 chunk and returns the updated VADState.
func (c *VADController) Analyze(ctx context.Context, pcm []byte, sampleRate int) (VADState, error) {
	if sampleRate <= 0 || len(pcm) < 2 {
		return c.state, nil
	}
	chunkSecs := float64(len(pcm)/2) / float64(sampleRate)
	vol := RMSVolume(pcm)

	speaking := false
	if vol >= c.params.MinVolume {
		conf, err := c.analyzer.VoiceConfidence(ctx, pcm, sampleRate)
		if err != nil {
			return c.state, err
		}
		speaking = conf >= c.params.Confidence
	}

	switch c.state {
	case VADStateQuiet:
		if speaking {
			c.elapsed = chunkSecs
			if c.elapsed >= c.params.StartSecs {
				c.state = VADStateSpeaking
				c.elapsed = 0
			} else {
				c.state = VADStateStarting
			}
		}
	case VADStateStarting:
		if speaking {
			c.elapsed += chunkSecs
			if c.elapsed >= c.params.StartSecs {
				c.state = VADStateSpeaking
				c.elapsed = 0
			}
		} else {
			c.state = VADStateQuiet
			c.elapsed = 0
		}
	case VADStateSpeaking:
		if !speaking {
			c.elapsed = chunkSecs
			if c.elapsed >= c.params.StopSecs {
				c.state = VADStateQuiet
				c.elapsed = 0
			} else {
				c.state = VADStateStopping
			}
		}
	case VADStateStopping:
		if speaking {
			c.state = VADStateSpeaking
			c.elapsed = 0
		} else {
			c.elapsed += chunkSecs
			if c.elapsed >= c.params.StopSecs {
				c.state = VADStateQuiet
				c.elapsed = 0
			}
		}
	}

	return c.state, nil
}
