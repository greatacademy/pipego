package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"strconv"
	"time"
)

// DeviceConfig configures zero-CGO live microphone capture and speaker playback
// backed by platform audio utilities (ffmpeg avfoundation on macOS, arecord/aplay
// or ffmpeg alsa/pulse on Linux, or sox).
type DeviceConfig struct {
	InputDevice   string // e.g. ":0" on macOS avfoundation or "default" on Linux ALSA
	OutputDevice  string // e.g. "default"
	SampleRate    int
	NumChannels   int
	ChunkDuration time.Duration
}

// SystemAudioSession manages live microphone capture and speaker playback subprocesses
// together with a bound Local Transport.
type SystemAudioSession struct {
	Transport *Transport
	micCmd    *exec.Cmd
	spkCmd    *exec.Cmd
	micOut    io.ReadCloser
	spkIn     io.WriteCloser
}

// StartSystemAudio launches zero-CGO live microphone and speaker audio streams
// and returns a ready-to-run SystemAudioSession.
func StartSystemAudio(ctx context.Context, cfg DeviceConfig) (*SystemAudioSession, error) {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.NumChannels <= 0 {
		cfg.NumChannels = 1
	}
	if cfg.ChunkDuration <= 0 {
		cfg.ChunkDuration = 20 * time.Millisecond
	}

	micCmd, err := BuildMicrophoneCommand(ctx, cfg)
	if err != nil {
		return nil, err
	}
	spkCmd, err := BuildSpeakerCommand(ctx, cfg)
	if err != nil {
		return nil, err
	}

	micOut, err := micCmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("microphone stdout pipe: %w", err)
	}
	spkIn, err := spkCmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("speaker stdin pipe: %w", err)
	}

	if err := micCmd.Start(); err != nil {
		return nil, fmt.Errorf("start microphone capture: %w", err)
	}
	if err := spkCmd.Start(); err != nil {
		_ = micCmd.Process.Kill()
		return nil, fmt.Errorf("start speaker playback: %w", err)
	}

	tr := NewTransport(Config{
		Reader:        micOut,
		Writer:        spkIn,
		SampleRate:    cfg.SampleRate,
		NumChannels:   cfg.NumChannels,
		ChunkDuration: cfg.ChunkDuration,
	})
	return &SystemAudioSession{
		Transport: tr,
		micCmd:    micCmd,
		spkCmd:    spkCmd,
		micOut:    micOut,
		spkIn:     spkIn,
	}, nil
}

// Close terminates the microphone and speaker subprocesses cleanly.
func (s *SystemAudioSession) Close() error {
	if s.spkIn != nil {
		_ = s.spkIn.Close()
	}
	if s.micOut != nil {
		_ = s.micOut.Close()
	}
	if s.micCmd != nil && s.micCmd.Process != nil {
		_ = s.micCmd.Process.Kill()
		_ = s.micCmd.Wait()
	}
	if s.spkCmd != nil && s.spkCmd.Process != nil {
		_ = s.spkCmd.Process.Kill()
		_ = s.spkCmd.Wait()
	}
	return nil
}

// BuildMicrophoneCommand constructs the OS-appropriate zero-CGO raw s16le PCM capture command.
func BuildMicrophoneCommand(ctx context.Context, cfg DeviceConfig) (*exec.Cmd, error) {
	sr := strconv.Itoa(max(8000, cfg.SampleRate))
	ch := strconv.Itoa(max(1, cfg.NumChannels))

	if runtime.GOOS == "linux" {
		if path, err := exec.LookPath("arecord"); err == nil {
			dev := cfg.InputDevice
			if dev == "" {
				dev = "default"
			}
			return exec.CommandContext(ctx, path, "-q", "-D", dev, "-f", "S16_LE", "-r", sr, "-c", ch, "-t", "raw"), nil
		}
	}
	if path, err := exec.LookPath("ffmpeg"); err == nil {
		if runtime.GOOS == "darwin" {
			dev := cfg.InputDevice
			if dev == "" {
				dev = ":0"
			}
			return exec.CommandContext(ctx, path, "-nostdin", "-loglevel", "error",
				"-f", "avfoundation", "-i", dev,
				"-ar", sr, "-ac", ch, "-f", "s16le", "pipe:1"), nil
		}
		dev := cfg.InputDevice
		if dev == "" {
			dev = "default"
		}
		return exec.CommandContext(ctx, path, "-nostdin", "-loglevel", "error",
			"-f", "alsa", "-i", dev,
			"-ar", sr, "-ac", ch, "-f", "s16le", "pipe:1"), nil
	}
	if path, err := exec.LookPath("rec"); err == nil {
		return exec.CommandContext(ctx, path, "-q", "-t", "raw", "-b", "16", "-e", "signed-integer", "-r", sr, "-c", ch, "-"), nil
	}
	return nil, errors.New("no zero-CGO microphone backend found (install ffmpeg, alsa-utils, or sox)")
}

// BuildSpeakerCommand constructs the OS-appropriate zero-CGO raw s16le PCM playback command.
func BuildSpeakerCommand(ctx context.Context, cfg DeviceConfig) (*exec.Cmd, error) {
	sr := strconv.Itoa(max(8000, cfg.SampleRate))
	ch := strconv.Itoa(max(1, cfg.NumChannels))

	if runtime.GOOS == "linux" {
		if path, err := exec.LookPath("aplay"); err == nil {
			dev := cfg.OutputDevice
			if dev == "" {
				dev = "default"
			}
			return exec.CommandContext(ctx, path, "-q", "-D", dev, "-f", "S16_LE", "-r", sr, "-c", ch, "-t", "raw"), nil
		}
	}
	if path, err := exec.LookPath("play"); err == nil {
		return exec.CommandContext(ctx, path, "-q", "-t", "raw", "-b", "16", "-e", "signed-integer", "-r", sr, "-c", ch, "-"), nil
	}
	if path, err := exec.LookPath("ffplay"); err == nil {
		return exec.CommandContext(ctx, path, "-nodisp", "-autoexit", "-loglevel", "error",
			"-f", "s16le", "-ar", sr, "-ac", ch, "-i", "pipe:0"), nil
	}
	return nil, errors.New("no zero-CGO speaker backend found (install ffplay, alsa-utils, or sox)")
}
