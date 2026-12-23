package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// BotConfig defines the layered configuration for `pipego serve` and `pipego run`,
// loaded in precedence order:
// Defaults -> Global $PIPEGO_HOME/config.{yaml,yml,toml,json} -> Project Config File -> PIPEGO_* Env -> CLI Flags.
type BotConfig struct {
	Addr                   string     `json:"addr" yaml:"addr"`
	Mode                   string     `json:"mode" yaml:"mode"`
	RealtimeProvider       string     `json:"realtime_provider" yaml:"realtime_provider"`
	Transport              string     `json:"transport" yaml:"transport"`
	STT                    string     `json:"stt" yaml:"stt"`
	LLM                    string     `json:"llm" yaml:"llm"`
	TTS                    string     `json:"tts" yaml:"tts"`
	Model                  string     `json:"model" yaml:"model"`
	Voice                  string     `json:"voice" yaml:"voice"`
	SystemPrompt           string     `json:"system_prompt" yaml:"system_prompt"`
	VADEnabled             bool       `json:"vad_enabled" yaml:"vad_enabled"`
	VADStopSecs            float64    `json:"vad_stop_secs" yaml:"vad_stop_secs"`
	SmartTurnEnabled       bool       `json:"smartturn_enabled" yaml:"smartturn_enabled"`
	SmartTurnThreshold     float64    `json:"smartturn_threshold" yaml:"smartturn_threshold"`
	FalseInterruption      bool       `json:"false_interruption" yaml:"false_interruption"`
	StreamPacer            bool       `json:"stream_pacer" yaml:"stream_pacer"`
	RecordDir              string     `json:"record_dir" yaml:"record_dir"`
	UploadsDir             string     `json:"uploads_dir" yaml:"uploads_dir"`
	RedactPII              bool       `json:"redact_pii" yaml:"redact_pii"`
	DrainTimeoutSec        int        `json:"drain_timeout_sec" yaml:"drain_timeout_sec"`
	WebRTCCodec            string     `json:"webrtc_codec" yaml:"webrtc_codec"`
	SIPAddr                string     `json:"sip_addr" yaml:"sip_addr"`
	LocalInputDevice       string     `json:"local_input_device" yaml:"local_input_device"`
	LocalOutputDevice      string     `json:"local_output_device" yaml:"local_output_device"`
	Harness                string     `json:"harness" yaml:"harness"`
	HarnessMode            string     `json:"harness_mode" yaml:"harness_mode"`
	HarnessWorkDir         string     `json:"harness_work_dir" yaml:"harness_work_dir"`
	HarnessInterruptPolicy string     `json:"harness_interrupt" yaml:"harness_interrupt"`
	HarnessInheritPiGHome  bool       `json:"harness_inherit_pig_home" yaml:"harness_inherit_pig_home"`
	HarnessRPCSocket       string     `json:"harness_rpc_socket" yaml:"harness_rpc_socket"`
	HarnessRPCCommand      string     `json:"harness_rpc_command" yaml:"harness_rpc_command"`
	HarnessNoSession       bool       `json:"harness_no_session" yaml:"harness_no_session"`
	HarnessThinkingLevel   string     `json:"harness_thinking_level" yaml:"harness_thinking_level"`
	HarnessDurableStore    string     `json:"harness_durable_store" yaml:"harness_durable_store"`
	HarnessDurablePath     string     `json:"harness_durable_path" yaml:"harness_durable_path"`
	HarnessApprovalPolicy  string     `json:"harness_approval_policy" yaml:"harness_approval_policy"`
	Home                   PipeGoHome `json:"-" yaml:"-"`
}

// LoadConfigOptions controls how LoadBotConfigWithOptions resolves global config
// and "auto" storage directories.
type LoadConfigOptions struct {
	Home           PipeGoHome
	NoGlobalConfig bool
}

// DefaultBotConfig returns sensible zero-configuration defaults for PipeGo agents.
func DefaultBotConfig() BotConfig {
	return BotConfig{
		Addr:                   ":7860",
		Mode:                   "cascade",
		RealtimeProvider:       "openai",
		Transport:              "websocket",
		STT:                    "none",
		LLM:                    "echo",
		TTS:                    "none",
		SystemPrompt:           "You are a helpful, concise voice assistant.",
		VADStopSecs:            0.8,
		SmartTurnThreshold:     0.5,
		DrainTimeoutSec:        15,
		WebRTCCodec:            "opus",
		SIPAddr:                "127.0.0.1:5060",
		Harness:                "none",
		HarnessMode:            "inline",
		HarnessInterruptPolicy: "steer",
		HarnessRPCCommand:      "pig",
		HarnessDurableStore:    "sqlite",
		HarnessApprovalPolicy:  "none",
	}
}

// LoadBotConfig loads a BotConfig using the resolved PIPEGO_HOME (when available),
// optional global config, optional project YAML/TOML/JSON file, and PIPEGO_* env vars.
func LoadBotConfig(path string) (BotConfig, error) {
	home, _ := ResolveHome("")
	return LoadBotConfigWithOptions(path, LoadConfigOptions{
		Home:           home,
		NoGlobalConfig: envBoolTrue(EnvNoGlobalConfig),
	})
}

// LoadBotConfigWithOptions loads a BotConfig in strict precedence order:
// Defaults -> Global $PIPEGO_HOME/config.* (unless disabled) -> Project config file -> PIPEGO_* env vars.
// It also resolves "auto" values for RecordDir and UploadsDir against opts.Home without
// creating any directories on disk.
func LoadBotConfigWithOptions(path string, opts LoadConfigOptions) (BotConfig, error) {
	cfg := DefaultBotConfig()
	cfg.Home = opts.Home

	if !opts.NoGlobalConfig && !envBoolTrue(EnvNoGlobalConfig) && opts.Home.ConfigFile != "" {
		if err := loadConfigFileInto(opts.Home.ConfigFile, &cfg); err != nil {
			return cfg, fmt.Errorf("load global config: %w", err)
		}
	}

	if strings.TrimSpace(path) != "" {
		resolvedPath := strings.TrimSpace(path)
		if expanded, err := expandTilde(resolvedPath); err == nil {
			resolvedPath = expanded
		}
		if err := loadConfigFileInto(resolvedPath, &cfg); err != nil {
			return cfg, err
		}
	}

	applyEnvOverrides(&cfg)
	cfg.RecordDir = opts.Home.ResolveAutoPath(cfg.RecordDir, opts.Home.RecordingsDir)
	cfg.UploadsDir = opts.Home.ResolveAutoPath(cfg.UploadsDir, opts.Home.UploadsDir)

	if cfg.Addr == "" {
		cfg.Addr = ":7860"
	}
	if cfg.Transport == "" {
		cfg.Transport = "websocket"
	}
	if cfg.LLM == "" {
		cfg.LLM = "echo"
	}
	if cfg.Mode == "" {
		cfg.Mode = "cascade"
	}
	if cfg.DrainTimeoutSec <= 0 {
		cfg.DrainTimeoutSec = 15
	}
	if cfg.Harness == "" {
		cfg.Harness = "none"
	}
	if cfg.HarnessMode == "" {
		cfg.HarnessMode = "inline"
	}
	if cfg.HarnessInterruptPolicy == "" {
		cfg.HarnessInterruptPolicy = "steer"
	}
	if cfg.HarnessRPCCommand == "" {
		cfg.HarnessRPCCommand = "pig"
	}
	if cfg.HarnessDurableStore == "" {
		cfg.HarnessDurableStore = "sqlite"
	}
	if cfg.HarnessApprovalPolicy == "" {
		cfg.HarnessApprovalPolicy = "none"
	}
	return cfg, nil
}

func loadConfigFileInto(path string, cfg *BotConfig) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read bot config %q: %w", path, err)
	}
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".toml":
		if err := parseTOMLInto(raw, cfg); err != nil {
			return fmt.Errorf("parse toml bot config %q: %w", path, err)
		}
	case ".json":
		if err := json.Unmarshal(raw, cfg); err != nil {
			return fmt.Errorf("parse json bot config %q: %w", path, err)
		}
	default:
		if err := yaml.Unmarshal(raw, cfg); err != nil {
			return fmt.Errorf("parse yaml bot config %q: %w", path, err)
		}
	}
	return nil
}

func applyEnvOverrides(cfg *BotConfig) {
	setStr := func(envKey string, dst *string) {
		if v, ok := os.LookupEnv(envKey); ok && strings.TrimSpace(v) != "" {
			*dst = strings.TrimSpace(v)
		}
	}
	setBool := func(envKey string, dst *bool) {
		if v, ok := os.LookupEnv(envKey); ok && strings.TrimSpace(v) != "" {
			if b, err := strconv.ParseBool(strings.TrimSpace(v)); err == nil {
				*dst = b
			}
		}
	}
	setFloat := func(envKey string, dst *float64) {
		if v, ok := os.LookupEnv(envKey); ok && strings.TrimSpace(v) != "" {
			if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
				*dst = f
			}
		}
	}
	setInt := func(envKey string, dst *int) {
		if v, ok := os.LookupEnv(envKey); ok && strings.TrimSpace(v) != "" {
			if i, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				*dst = i
			}
		}
	}

	setStr("PIPEGO_ADDR", &cfg.Addr)
	setStr("PIPEGO_MODE", &cfg.Mode)
	setStr("PIPEGO_REALTIME_PROVIDER", &cfg.RealtimeProvider)
	setStr("PIPEGO_TRANSPORT", &cfg.Transport)
	setStr("PIPEGO_STT", &cfg.STT)
	setStr("PIPEGO_LLM", &cfg.LLM)
	setStr("PIPEGO_TTS", &cfg.TTS)
	setStr("PIPEGO_MODEL", &cfg.Model)
	setStr("PIPEGO_VOICE", &cfg.Voice)
	setStr("PIPEGO_SYSTEM_PROMPT", &cfg.SystemPrompt)
	setBool("PIPEGO_VAD_ENABLED", &cfg.VADEnabled)
	setFloat("PIPEGO_VAD_STOP_SECS", &cfg.VADStopSecs)
	setBool("PIPEGO_SMARTTURN_ENABLED", &cfg.SmartTurnEnabled)
	setFloat("PIPEGO_SMARTTURN_THRESHOLD", &cfg.SmartTurnThreshold)
	setBool("PIPEGO_FALSE_INTERRUPTION", &cfg.FalseInterruption)
	setBool("PIPEGO_STREAM_PACER", &cfg.StreamPacer)
	setStr("PIPEGO_RECORD_DIR", &cfg.RecordDir)
	setStr("PIPEGO_UPLOADS_DIR", &cfg.UploadsDir)
	setBool("PIPEGO_REDACT_PII", &cfg.RedactPII)
	setInt("PIPEGO_DRAIN_TIMEOUT_SEC", &cfg.DrainTimeoutSec)
	setStr("PIPEGO_WEBRTC_CODEC", &cfg.WebRTCCodec)
	setStr("PIPEGO_SIP_ADDR", &cfg.SIPAddr)
	setStr("PIPEGO_LOCAL_INPUT_DEVICE", &cfg.LocalInputDevice)
	setStr("PIPEGO_LOCAL_OUTPUT_DEVICE", &cfg.LocalOutputDevice)
	setStr("PIPEGO_HARNESS", &cfg.Harness)
	setStr("PIPEGO_HARNESS_MODE", &cfg.HarnessMode)
	setStr("PIPEGO_HARNESS_WORK_DIR", &cfg.HarnessWorkDir)
	setStr("PIPEGO_HARNESS_INTERRUPT", &cfg.HarnessInterruptPolicy)
	setBool("PIPEGO_HARNESS_INHERIT_PIG_HOME", &cfg.HarnessInheritPiGHome)
	setStr("PIPEGO_HARNESS_RPC_SOCKET", &cfg.HarnessRPCSocket)
	setStr("PIPEGO_HARNESS_RPC_COMMAND", &cfg.HarnessRPCCommand)
	setBool("PIPEGO_HARNESS_NO_SESSION", &cfg.HarnessNoSession)
	setStr("PIPEGO_HARNESS_THINKING_LEVEL", &cfg.HarnessThinkingLevel)
	setStr("PIPEGO_HARNESS_DURABLE_STORE", &cfg.HarnessDurableStore)
	setStr("PIPEGO_HARNESS_DURABLE_PATH", &cfg.HarnessDurablePath)
	setStr("PIPEGO_HARNESS_APPROVAL_POLICY", &cfg.HarnessApprovalPolicy)
}

// parseTOMLInto parses flat and sectioned TOML key = value settings into BotConfig without external deps.
func parseTOMLInto(raw []byte, cfg *BotConfig) error {
	flat := make(map[string]any)
	section := ""
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(stripTOMLComment(scanner.Text()))
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.ToLower(strings.TrimSpace(line[1 : len(line)-1]))
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			return fmt.Errorf("line %d: expected key = value", lineNo)
		}
		key := strings.ToLower(strings.TrimSpace(line[:eq]))
		valRaw := strings.TrimSpace(line[eq+1:])
		fullKey := key
		if section != "" && section != "pipego" && section != "bot" {
			fullKey = section + "_" + key
		}
		val, err := parseTOMLScalar(valRaw)
		if err != nil {
			return fmt.Errorf("line %d (%s): %w", lineNo, fullKey, err)
		}
		flat[fullKey] = val
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	encoded, err := json.Marshal(flat)
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, cfg)
}

func stripTOMLComment(line string) string {
	inQuote := byte(0)
	escaped := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && inQuote == '"' {
			escaped = true
			continue
		}
		if (c == '"' || c == '\'') && inQuote == 0 {
			inQuote = c
			continue
		}
		if c == inQuote {
			inQuote = 0
			continue
		}
		if c == '#' && inQuote == 0 {
			return line[:i]
		}
	}
	return line
}

func parseTOMLScalar(s string) (any, error) {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		if s[0] == '\'' {
			return s[1 : len(s)-1], nil
		}
		return strconv.Unquote(s)
	}
	if s == "true" || s == "false" {
		return s == "true", nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f, nil
	}
	return s, nil
}
