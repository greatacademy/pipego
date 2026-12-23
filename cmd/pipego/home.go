package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/greatacademy/pipego/smartturn"
)

const (
	// EnvPipeGoHome overrides the PipeGo CLI home directory.
	EnvPipeGoHome = "PIPEGO_HOME"
	// EnvNoGlobalConfig disables loading $PIPEGO_HOME/config.{yaml,yml,toml,json} when truthy.
	EnvNoGlobalConfig = "PIPEGO_NO_GLOBAL_CONFIG"

	smartTurnModelFileName = "smart-turn-v3.2-cpu.onnx"
)

// PipeGoHome describes the resolved PipeGo CLI home directory layout.
// Directories are never created automatically during resolution; callers must
// create them lazily via EnsureDir only when writing persistent state or cache.
type PipeGoHome struct {
	Root          string `json:"root"`
	Source        string `json:"source"` // "flag", "env", "xdg", or "default"
	ConfigFile    string `json:"config_file,omitempty"`
	ModelsDir     string `json:"models_dir"`
	NativeLibDir  string `json:"native_lib_dir"`
	CacheDir      string `json:"cache_dir"`
	DataDir       string `json:"data_dir"`
	RecordingsDir string `json:"recordings_dir"`
	UploadsDir    string `json:"uploads_dir"`
	EvalsDir      string `json:"evals_dir"`
	AgentDir      string `json:"agent_dir"`
	SessionsDir   string `json:"sessions_dir"`
	DurableDir    string `json:"durable_dir"`
	DurableDBPath string `json:"durable_db_path"`
}

// ResolveHome determines the active PipeGo CLI home directory using the precedence:
//
//  1. Explicit flag override (--home)
//  2. PIPEGO_HOME environment variable
//  3. $XDG_CONFIG_HOME/pipego
//  4. ~/.pipego
//
// ResolveHome is strictly read-only and never creates directories on disk.
func ResolveHome(flagOverride string) (PipeGoHome, error) {
	var raw, source string
	switch {
	case strings.TrimSpace(flagOverride) != "":
		raw = strings.TrimSpace(flagOverride)
		source = "flag"
	case strings.TrimSpace(os.Getenv(EnvPipeGoHome)) != "":
		raw = strings.TrimSpace(os.Getenv(EnvPipeGoHome))
		source = "env"
	case strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")) != "":
		xdg, err := expandTilde(strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")))
		if err != nil {
			return PipeGoHome{}, fmt.Errorf("expand XDG_CONFIG_HOME: %w", err)
		}
		raw = filepath.Join(xdg, "pipego")
		source = "xdg"
	default:
		userHome, err := os.UserHomeDir()
		if err != nil {
			return PipeGoHome{}, fmt.Errorf("resolve user home directory: %w", err)
		}
		raw = filepath.Join(userHome, ".pipego")
		source = "default"
	}

	expanded, err := expandTilde(raw)
	if err != nil {
		return PipeGoHome{}, fmt.Errorf("expand pipego home %q: %w", raw, err)
	}
	root := filepath.Clean(expanded)
	if abs, absErr := filepath.Abs(root); absErr == nil {
		root = abs
	}

	modelsDir := filepath.Join(root, "models")
	dataDir := filepath.Join(root, "data")
	agentDir := filepath.Join(root, "agent")

	home := PipeGoHome{
		Root:          root,
		Source:        source,
		ModelsDir:     modelsDir,
		NativeLibDir:  filepath.Join(modelsDir, "lib"),
		CacheDir:      filepath.Join(root, "cache"),
		DataDir:       dataDir,
		RecordingsDir: filepath.Join(dataDir, "recordings"),
		UploadsDir:    filepath.Join(dataDir, "uploads"),
		EvalsDir:      filepath.Join(dataDir, "evals"),
		AgentDir:      agentDir,
		SessionsDir:   filepath.Join(agentDir, "sessions"),
		DurableDir:    filepath.Join(agentDir, "durable"),
		DurableDBPath: filepath.Join(agentDir, "durable", "state.db"),
	}
	home.ConfigFile = findGlobalConfigFile(root)
	return home, nil
}

// Exists reports whether the resolved home root directory currently exists on disk.
func (h PipeGoHome) Exists() bool {
	if h.Root == "" {
		return false
	}
	fi, err := os.Stat(h.Root)
	return err == nil && fi.IsDir()
}

// EnsureDir lazily creates dir (and any missing parent directories) with owner-only
// 0700 permissions.
func (h PipeGoHome) EnsureDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %q: %w", dir, err)
	}
	return nil
}

// ResolveAutoPath expands "auto" (case-insensitive) to autoTarget, keeps empty strings
// empty (feature disabled), and expands leading "~" on explicit paths.
func (h PipeGoHome) ResolveAutoPath(val, autoTarget string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return ""
	}
	if strings.EqualFold(trimmed, "auto") {
		return autoTarget
	}
	if expanded, err := expandTilde(trimmed); err == nil {
		return filepath.Clean(expanded)
	}
	return trimmed
}

// DiscoverSmartTurnModel returns the path to $PIPEGO_HOME/models/smart-turn-v3.2-cpu.onnx
// if present as a regular file, or "" otherwise.
func (h PipeGoHome) DiscoverSmartTurnModel() string {
	if h.ModelsDir == "" {
		return ""
	}
	p := filepath.Join(h.ModelsDir, smartTurnModelFileName)
	if isRegularFile(p) {
		return p
	}
	return ""
}

// DiscoverNativeLib looks for a platform-specific shared library matching baseName
// (e.g. "libpipego_smartturn", "libpipego_moq", "libpipego_daily", "libdaily_core")
// inside $PIPEGO_HOME/models/lib/.
func (h PipeGoHome) DiscoverNativeLib(baseName string) string {
	if h.NativeLibDir == "" || strings.TrimSpace(baseName) == "" {
		return ""
	}
	for _, name := range platformLibCandidates(baseName) {
		p := filepath.Join(h.NativeLibDir, name)
		if isRegularFile(p) {
			return p
		}
	}
	return ""
}

// DetectedNativeLibs returns a map of known PipeGo native bridge names to their
// discovered file paths under $PIPEGO_HOME/models/lib/.
func (h PipeGoHome) DetectedNativeLibs() map[string]string {
	known := []struct {
		key      string
		baseName string
	}{
		{key: "smartturn", baseName: "libpipego_smartturn"},
		{key: "moq", baseName: "libpipego_moq"},
		{key: "daily", baseName: "libpipego_daily"},
		{key: "daily_core", baseName: "libdaily_core"},
	}
	found := make(map[string]string)
	for _, item := range known {
		if p := h.DiscoverNativeLib(item.baseName); p != "" {
			found[item.key] = p
		}
	}
	return found
}

// SmartTurnOptions constructs smartturn.NativeOption values wired to $PIPEGO_HOME
// without overriding explicit PIPEGO_SMARTTURN_* or PIPEGO_NATIVE_CACHE_DIR env vars.
// Set allowCacheWrite=false in read-only diagnostic commands so $PIPEGO_HOME/cache is
// never created unexpectedly.
func (h PipeGoHome) SmartTurnOptions(allowCacheWrite bool) []smartturn.NativeOption {
	var opts []smartturn.NativeOption
	if strings.TrimSpace(os.Getenv(smartturn.EnvLibraryPath)) == "" {
		if lib := h.DiscoverNativeLib("libpipego_smartturn"); lib != "" {
			opts = append(opts, smartturn.WithLibraryPath(lib))
		}
	}
	if strings.TrimSpace(os.Getenv(smartturn.EnvModelPath)) == "" {
		if model := h.DiscoverSmartTurnModel(); model != "" {
			opts = append(opts, smartturn.WithModelPath(model))
		}
	}
	if allowCacheWrite && h.CacheDir != "" && strings.TrimSpace(os.Getenv(smartturn.EnvCacheDir)) == "" {
		opts = append(opts, smartturn.WithCacheDir(filepath.Join(h.CacheDir, "native")))
	}
	return opts
}

func findGlobalConfigFile(root string) string {
	for _, name := range []string{"config.yaml", "config.yml", "config.toml", "config.json"} {
		p := filepath.Join(root, name)
		if isRegularFile(p) {
			return p
		}
	}
	return ""
}

func platformLibCandidates(baseName string) []string {
	switch runtime.GOOS {
	case "darwin":
		return []string{baseName + ".dylib"}
	case "windows":
		candidates := []string{baseName + ".dll"}
		if trimmed, ok := strings.CutPrefix(baseName, "lib"); ok {
			candidates = append(candidates, trimmed+".dll")
		}
		return candidates
	default:
		return []string{baseName + ".so"}
	}
}

func isRegularFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

func expandTilde(path string) (string, error) {
	if path == "" || path[0] != '~' {
		return path, nil
	}
	if len(path) > 1 && path[1] != '/' && path[1] != filepath.Separator {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if len(path) == 1 {
		return home, nil
	}
	return filepath.Join(home, path[2:]), nil
}

func envBoolTrue(key string) bool {
	v, ok := os.LookupEnv(key)
	if !ok {
		return false
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	return err == nil && b
}
