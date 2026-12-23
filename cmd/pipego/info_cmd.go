package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/dsp"
	pigdur "github.com/greatacademy/pipego/harness/pig/durable"
	pigembed "github.com/greatacademy/pipego/harness/pig/embed"
	"github.com/greatacademy/pipego/smartturn"
)

// Build-time variables overridden via -ldflags when cutting releases.
var (
	version   = "0.1.0-dev"
	gitCommit = ""
	buildDate = ""
)

type versionInfo struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"build_date,omitempty"`
	GoVersion string `json:"go_version"`
	OSArch    string `json:"os_arch"`
	Modified  bool   `json:"modified,omitempty"`
}

func buildVersionInfo() versionInfo {
	info := versionInfo{
		Version:   version,
		Commit:    gitCommit,
		BuildDate: buildDate,
		GoVersion: runtime.Version(),
		OSArch:    runtime.GOOS + "/" + runtime.GOARCH,
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if info.Version == "0.1.0-dev" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			info.Version = bi.Main.Version
		}
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				if info.Commit == "" {
					if len(s.Value) > 12 {
						info.Commit = s.Value[:12]
					} else {
						info.Commit = s.Value
					}
				}
			case "vcs.time":
				if info.BuildDate == "" {
					info.BuildDate = s.Value
				}
			case "vcs.modified":
				info.Modified = s.Value == "true"
			}
		}
	}
	if info.Commit == "" {
		info.Commit = "unknown"
	}
	return info
}

func newVersionCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print PipeGo CLI version and build metadata",
		RunE: func(cmd *cobra.Command, _ []string) error {
			vi := buildVersionInfo()
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(vi)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "pipego %s (commit=%s, go=%s, %s)\n",
				vi.Version, vi.Commit, vi.GoVersion, vi.OSArch)
			return err
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output version metadata as JSON")
	return cmd
}

type catalogEntry struct {
	Name        string `json:"name"`
	Category    string `json:"category"`
	EnvVar      string `json:"env_var,omitempty"`
	Description string `json:"description"`
}

var capabilityCatalog = []catalogEntry{
	// Transports
	{Name: "websocket", Category: "transports", Description: "RTVI WebSocket server (/ws)"},
	{Name: "protobuf", Category: "transports", Description: "Pipecat WebSocket ProtobufFrameSerializer (/ws, @pipecat-ai/websocket-transport default)"},
	{Name: "webrtc", Category: "transports", Description: "SmallWebRTC P2P (/api/offer, Trickle ICE, /webrtc-ui)"},
	{Name: "sip", Category: "transports", Description: "SIP / RTP telephony (G.722 / PCMU / PCMA)"},
	{Name: "local", Category: "transports", Description: "Local system microphone & speaker"},
	{Name: "twilio", Category: "transports", Description: "Twilio Media Streams WebSocket (μ-law)"},
	{Name: "telnyx", Category: "transports", Description: "Telnyx Media Streaming WebSocket"},
	{Name: "plivo", Category: "transports", Description: "Plivo Audio Streaming WebSocket"},
	{Name: "vonage", Category: "transports", Description: "Vonage Audio Connector WebSocket"},
	{Name: "genesys", Category: "transports", Description: "Genesys Cloud AudioHook WebSocket"},
	{Name: "exotel", Category: "transports", Description: "Exotel Media Streams WebSocket"},
	{Name: "jambonz", Category: "transports", Description: "Jambonz WebSocket audio stream"},
	{Name: "amazon_connect", Category: "transports", Description: "Amazon Connect telephony WebSocket"},

	// STT
	{Name: "deepgram", Category: "stt", EnvVar: "DEEPGRAM_API_KEY", Description: "Deepgram Nova streaming WebSocket STT"},
	{Name: "assemblyai", Category: "stt", EnvVar: "ASSEMBLYAI_API_KEY", Description: "AssemblyAI Universal-Streaming WebSocket STT"},
	{Name: "azure", Category: "stt", EnvVar: "AZURE_SPEECH_KEY", Description: "Azure Cognitive Speech STT"},
	{Name: "openai", Category: "stt", EnvVar: "OPENAI_API_KEY", Description: "OpenAI Whisper segmented STT"},
	{Name: "groq", Category: "stt", EnvVar: "GROQ_API_KEY", Description: "Groq Whisper segmented STT"},
	{Name: "aws", Category: "stt", EnvVar: "AWS_ACCESS_KEY_ID", Description: "AWS Transcribe Streaming STT"},
	{Name: "gladia", Category: "stt", EnvVar: "GLADIA_API_KEY", Description: "Gladia Live WebSocket STT"},
	{Name: "soniox", Category: "stt", EnvVar: "SONIOX_API_KEY", Description: "Soniox real-time STT"},
	{Name: "speechmatics", Category: "stt", EnvVar: "SPEECHMATICS_API_KEY", Description: "Speechmatics real-time STT"},

	// LLM
	{Name: "echo", Category: "llm", Description: "Built-in offline echo LLM for smoke tests & evals"},
	{Name: "openai", Category: "llm", EnvVar: "OPENAI_API_KEY", Description: "OpenAI Chat Completions streaming LLM"},
	{Name: "openai-responses", Category: "llm", EnvVar: "OPENAI_API_KEY", Description: "OpenAI Responses API (/v1/responses) with stateful chaining & built-in tools"},
	{Name: "anthropic", Category: "llm", EnvVar: "ANTHROPIC_API_KEY", Description: "Anthropic Claude Messages streaming LLM"},
	{Name: "google", Category: "llm", EnvVar: "GEMINI_API_KEY", Description: "Google Gemini streaming LLM"},
	{Name: "bedrock", Category: "llm", EnvVar: "AWS_ACCESS_KEY_ID", Description: "AWS Bedrock ConverseStream LLM"},
	{Name: "groq", Category: "llm", EnvVar: "GROQ_API_KEY", Description: "Groq OpenAI-compatible fast inference"},
	{Name: "deepseek", Category: "llm", EnvVar: "DEEPSEEK_API_KEY", Description: "DeepSeek OpenAI-compatible LLM"},
	{Name: "ollama", Category: "llm", Description: "Local Ollama OpenAI-compatible server"},
	{Name: "openrouter", Category: "llm", EnvVar: "OPENROUTER_API_KEY", Description: "OpenRouter unified LLM gateway"},
	{Name: "xai", Category: "llm", EnvVar: "XAI_API_KEY", Description: "xAI Grok LLM"},
	{Name: "mistral", Category: "llm", EnvVar: "MISTRAL_API_KEY", Description: "Mistral AI LLM"},
	{Name: "qwen", Category: "llm", EnvVar: "DASHSCOPE_API_KEY", Description: "Alibaba DashScope Qwen LLM"},
	{Name: "together", Category: "llm", EnvVar: "TOGETHER_API_KEY", Description: "Together AI LLM"},
	{Name: "cerebras", Category: "llm", EnvVar: "CEREBRAS_API_KEY", Description: "Cerebras ultra-low-latency LLM"},
	{Name: "fireworks", Category: "llm", EnvVar: "FIREWORKS_API_KEY", Description: "Fireworks AI LLM"},
	{Name: "sambanova", Category: "llm", EnvVar: "SAMBANOVA_API_KEY", Description: "SambaNova Cloud LLM"},
	{Name: "perplexity", Category: "llm", EnvVar: "PERPLEXITY_API_KEY", Description: "Perplexity Sonar LLM"},
	{Name: "nebius", Category: "llm", EnvVar: "NEBIUS_API_KEY", Description: "Nebius AI Studio LLM"},
	{Name: "novita", Category: "llm", EnvVar: "NOVITA_API_KEY", Description: "Novita AI LLM"},
	{Name: "baseten", Category: "llm", EnvVar: "BASETEN_API_KEY", Description: "Baseten Model APIs"},

	// TTS
	{Name: "openai", Category: "tts", EnvVar: "OPENAI_API_KEY", Description: "OpenAI Audio Speech streaming PCM TTS"},
	{Name: "deepgram", Category: "tts", EnvVar: "DEEPGRAM_API_KEY", Description: "Deepgram Aura streaming TTS"},
	{Name: "cartesia", Category: "tts", EnvVar: "CARTESIA_API_KEY", Description: "Cartesia Sonic ultra-low-latency WebSocket TTS"},
	{Name: "elevenlabs", Category: "tts", EnvVar: "ELEVENLABS_API_KEY", Description: "ElevenLabs WebSocket TTS with word timestamps"},
	{Name: "azure", Category: "tts", EnvVar: "AZURE_SPEECH_KEY", Description: "Azure Neural Speech TTS"},
	{Name: "polly", Category: "tts", EnvVar: "AWS_ACCESS_KEY_ID", Description: "AWS Polly Neural PCM TTS"},
	{Name: "fish", Category: "tts", EnvVar: "FISH_API_KEY", Description: "Fish Audio streaming TTS"},
	{Name: "minimax", Category: "tts", EnvVar: "MINIMAX_API_KEY", Description: "MiniMax speech synthesis"},
	{Name: "rime", Category: "tts", EnvVar: "RIME_API_KEY", Description: "Rime low-latency TTS"},

	// Realtime
	{Name: "openai", Category: "realtime", EnvVar: "OPENAI_API_KEY", Description: "OpenAI Realtime speech-to-speech WebSocket"},
	{Name: "google", Category: "realtime", EnvVar: "GEMINI_API_KEY", Description: "Google Gemini Multimodal Live WebSocket"},
	{Name: "azure-voice-live", Category: "realtime", EnvVar: "AZURE_VOICE_LIVE_API_KEY", Description: "Azure AI Foundry Voice Live S2S (Semantic VAD, Deep Noise Suppression, Neural HD)"},

	// Agent Harness
	{Name: "pig-embed", Category: "harness", Description: "In-process embedded PiG coding agent harness scoped to $PIPEGO_HOME/agent"},
	{Name: "pig-durable", Category: "harness", Description: "In-process crash-recoverable PiG Durable harness (pure-Go SQLite/JSONL, parked approvals & signals)"},
	{Name: "pig-rpc", Category: "harness", Description: "Out-of-process PiG/Pi JSONL RPC harness (stdio subprocess or --listen Unix socket)"},
}

func newListCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "list [transports|stt|llm|tts|realtime|harness]",
		Short: "List all supported transports, STT, LLM, TTS, Realtime, and Agent Harness providers",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filter := ""
			if len(args) == 1 {
				filter = strings.ToLower(strings.TrimSpace(args[0]))
			}
			var items []catalogEntry
			for _, e := range capabilityCatalog {
				if filter == "" || e.Category == filter {
					items = append(items, e)
				}
			}
			if len(items) == 0 {
				return fmt.Errorf("unknown category %q (choose transports, stt, llm, tts, realtime, or harness)", filter)
			}
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(items)
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "CATEGORY\tNAME\tENV VAR\tDESCRIPTION")
			for _, it := range items {
				env := it.EnvVar
				if env == "" {
					env = "-"
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", it.Category, it.Name, env, it.Description)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output catalog as JSON")
	return cmd
}

type doctorCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"` // "ok", "warn", "error"
	Detail string `json:"detail"`
}

func formatHomeDoctorDetail(home PipeGoHome, noGlobal bool) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("source=%s", home.Source))
	parts = append(parts, fmt.Sprintf("exists=%t", home.Exists()))
	switch {
	case noGlobal:
		parts = append(parts, "config=disabled")
	case home.ConfigFile != "":
		parts = append(parts, "config="+filepath.Base(home.ConfigFile))
	default:
		parts = append(parts, "config=none")
	}
	if model := home.DiscoverSmartTurnModel(); model != "" {
		parts = append(parts, "models="+filepath.Base(model))
	}
	if libs := home.DetectedNativeLibs(); len(libs) > 0 {
		names := slices.Sorted(maps.Keys(libs))
		parts = append(parts, "native_libs="+strings.Join(names, ","))
	}
	return fmt.Sprintf("%s (%s)", home.Root, strings.Join(parts, ", "))
}

func runDoctorChecks(ctx context.Context, home PipeGoHome, noGlobal bool) []doctorCheck {
	vi := buildVersionInfo()
	checks := []doctorCheck{
		{
			Name:   "runtime",
			Status: "ok",
			Detail: fmt.Sprintf("pipego %s (%s, %s, commit=%s)", vi.Version, vi.GoVersion, vi.OSArch, vi.Commit),
		},
		{
			Name:   "pipego-home",
			Status: "ok",
			Detail: formatHomeDoctorDetail(home, noGlobal),
		},
	}

	// Check Silero VAD WASM runtime.
	if dspRT, err := dsp.NewRuntime(ctx); err != nil {
		checks = append(checks, doctorCheck{Name: "silero-vad-wasm", Status: "error", Detail: err.Error()})
	} else {
		sess, sErr := dspRT.NewSession(ctx)
		if sErr != nil {
			checks = append(checks, doctorCheck{Name: "silero-vad-wasm", Status: "error", Detail: sErr.Error()})
		} else {
			if iErr := sess.InitSileroVAD(ctx); iErr != nil {
				checks = append(checks, doctorCheck{Name: "silero-vad-wasm", Status: "error", Detail: iErr.Error()})
			} else {
				checks = append(checks, doctorCheck{Name: "silero-vad-wasm", Status: "ok", Detail: "WASM Silero VAD initialized"})
			}
			_ = sess.Close(ctx)
		}
		_ = dspRT.Close(ctx)
	}

	// Check SmartTurn v3.2 native runtime (caches extracted dylib under $PIPEGO_HOME/cache/native).
	if stRT, err := smartturn.NewNativeRuntime(home.SmartTurnOptions(true)...); err != nil {
		checks = append(checks, doctorCheck{Name: "smartturn-v3.2", Status: "warn", Detail: err.Error()})
	} else {
		detail := "pure-Go ONNX fallback"
		if !stRT.IsPureGoFallback() && stRT.LibraryPath() != "" {
			detail = "loaded " + stRT.LibraryPath()
		}
		checks = append(checks, doctorCheck{Name: "smartturn-v3.2", Status: "ok", Detail: detail})
		_ = stRT.Close()
	}

	// Report embedded PiG agent harness state under $PIPEGO_HOME/agent and external `pig` CLI availability.
	var agentParts []string
	agentParts = append(agentParts, fmt.Sprintf("auth=%t", isRegularFile(filepath.Join(home.AgentDir, "auth.json"))))
	agentParts = append(agentParts, fmt.Sprintf("models=%t", isRegularFile(filepath.Join(home.AgentDir, "models.json"))))
	if sessions, sErr := pigembed.ListSessions(home.SessionsDir); sErr == nil {
		agentParts = append(agentParts, fmt.Sprintf("sessions=%d", len(sessions)))
	} else {
		agentParts = append(agentParts, "sessions=0")
	}
	if isRegularFile(home.DurableDBPath) {
		db := pigdur.NewBackend(pigdur.Config{
			StorageKind:               pigdur.StorageSQLite,
			StoragePath:               home.DurableDBPath,
			AgentDir:                  home.AgentDir,
			ReadOnly:                  true,
			DisableBuiltinCodingTools: true,
		})
		if convs, cErr := db.ListConversations(ctx); cErr == nil {
			agentParts = append(agentParts, fmt.Sprintf("durable_convs=%d", len(convs)))
		}
		if pending, pErr := db.ListPendingApprovals(ctx); pErr == nil {
			agentParts = append(agentParts, fmt.Sprintf("pending_approvals=%d", len(pending)))
		}
		_ = db.Close()
	}
	if pigPath, pErr := exec.LookPath("pig"); pErr == nil {
		agentParts = append(agentParts, "external_pig="+pigPath)
	} else {
		agentParts = append(agentParts, "external_pig=none")
	}
	checks = append(checks, doctorCheck{
		Name:   "agent-harness",
		Status: "ok",
		Detail: fmt.Sprintf("pig-embed ready at %s (%s)", home.AgentDir, strings.Join(agentParts, ", ")),
	})

	// Report which provider credentials are configured in the environment.
	envKeys := []string{
		"OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY",
		"DEEPGRAM_API_KEY", "CARTESIA_API_KEY", "ELEVENLABS_API_KEY",
		"ASSEMBLYAI_API_KEY", "GROQ_API_KEY",
	}
	var present []string
	for _, k := range envKeys {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			present = append(present, k)
		}
	}
	if len(present) == 0 {
		checks = append(checks, doctorCheck{
			Name:   "provider-keys",
			Status: "warn",
			Detail: "no cloud AI API keys detected in env (offline echo/VAD/SmartTurn modes work without keys)",
		})
	} else {
		checks = append(checks, doctorCheck{
			Name:   "provider-keys",
			Status: "ok",
			Detail: "configured: " + strings.Join(present, ", "),
		})
	}
	return checks
}

func newDoctorCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Diagnose local PipeGo runtime (PIPEGO_HOME, Silero VAD WASM, SmartTurn v3.2 ONNX, provider env vars)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, noGlobal, err := resolveCmdHome(cmd)
			if err != nil {
				return err
			}
			checks := runDoctorChecks(cmd.Context(), home, noGlobal)
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(checks)
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "CHECK\tSTATUS\tDETAIL")
			for _, c := range checks {
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\n", c.Name, strings.ToUpper(c.Status), c.Detail)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output diagnostics as JSON")
	return cmd
}
