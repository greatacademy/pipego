package harness

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// AppHomeConfig controls how a monolithic or embedded application resolves its
// own isolated home directory (credentials, settings, skills, extensions, and
// persisted JSONL sessions) so it does not collide with a user's personal
// `~/.pig` CLI installation unless explicitly requested.
type AppHomeConfig struct {
	// AppName identifies the application (e.g. "my-voice-studio"). When HomeDir
	// is empty and InheritPiGHome is false, AppName selects `<UserConfigDir>/<AppName>`
	// and defaults the environment override to `<APPNAME>_HOME`.
	AppName string

	// HomeDir explicitly pins the application home directory (leading `~` is
	// expanded). Takes highest precedence over environment variables and defaults.
	HomeDir string

	// EnvVar overrides the environment variable name checked for HomeDir
	// (defaults to `<UPPER_SANITIZED_APPNAME>_HOME`).
	EnvVar string

	// AgentDir optionally overrides `<HomeDir>/agent` (holds auth.json,
	// models.json, settings.json, skills/, extensions/).
	AgentDir string

	// SessionDir optionally overrides `<HomeDir>/sessions`.
	SessionDir string

	// CacheDir optionally overrides `<HomeDir>/cache`.
	CacheDir string

	// InheritPiGHome opts into sharing the global PiG CLI home (`PIG_HOME` /
	// `PIG_CODING_AGENT_DIR` / `~/.pig`) when HomeDir and EnvVar are unset.
	// Defaults to false so standalone apps remain strictly isolated.
	InheritPiGHome bool
}

// AppHome holds the resolved directory paths for an application's harness state.
type AppHome struct {
	AppName      string
	RootDir      string
	AgentDir     string
	SessionDir   string
	CacheDir     string
	InheritedPiG bool
}

// ResolveAppHome resolves an isolated application home layout from cfg without
// mutating process-wide environment variables.
func ResolveAppHome(cfg AppHomeConfig) (AppHome, error) {
	appName := strings.TrimSpace(cfg.AppName)
	if appName == "" {
		appName = "pipego"
	}

	var (
		rootDir   string
		agentDir  string
		inherited bool
	)

	if strings.TrimSpace(cfg.HomeDir) != "" {
		expanded, err := expandTilde(cfg.HomeDir)
		if err != nil {
			return AppHome{}, fmt.Errorf("resolve home dir %q: %w", cfg.HomeDir, err)
		}
		rootDir = expanded
	} else {
		envVar := strings.TrimSpace(cfg.EnvVar)
		if envVar == "" {
			envVar = sanitizeEnvPrefix(appName) + "_HOME"
		}
		if v := strings.TrimSpace(os.Getenv(envVar)); v != "" {
			expanded, err := expandTilde(v)
			if err != nil {
				return AppHome{}, fmt.Errorf("resolve %s=%q: %w", envVar, v, err)
			}
			rootDir = expanded
		} else if cfg.InheritPiGHome {
			inherited = true
			if v := strings.TrimSpace(os.Getenv("PIG_HOME")); v != "" {
				expanded, err := expandTilde(v)
				if err != nil {
					return AppHome{}, fmt.Errorf("resolve PIG_HOME=%q: %w", v, err)
				}
				rootDir = expanded
			} else if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
				rootDir = filepath.Join(xdg, "pig")
			} else {
				uHome, err := os.UserHomeDir()
				if err != nil {
					return AppHome{}, fmt.Errorf("resolve user home: %w", err)
				}
				rootDir = filepath.Join(uHome, ".pig")
			}
			if v := strings.TrimSpace(os.Getenv("PIG_CODING_AGENT_DIR")); v != "" {
				expanded, err := expandTilde(v)
				if err != nil {
					return AppHome{}, fmt.Errorf("resolve PIG_CODING_AGENT_DIR=%q: %w", v, err)
				}
				agentDir = expanded
			}
		} else {
			if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
				rootDir = filepath.Join(cfgDir, appName)
			} else {
				uHome, err := os.UserHomeDir()
				if err != nil {
					return AppHome{}, fmt.Errorf("resolve user home: %w", err)
				}
				rootDir = filepath.Join(uHome, "."+appName)
			}
		}
	}

	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return AppHome{}, fmt.Errorf("abs root dir %q: %w", rootDir, err)
	}
	rootDir = absRoot

	if strings.TrimSpace(cfg.AgentDir) != "" {
		expanded, err := expandTilde(cfg.AgentDir)
		if err != nil {
			return AppHome{}, fmt.Errorf("resolve agent dir %q: %w", cfg.AgentDir, err)
		}
		agentDir = expanded
	} else if agentDir == "" {
		agentDir = filepath.Join(rootDir, "agent")
	}

	sessionDir := filepath.Join(rootDir, "sessions")
	if strings.TrimSpace(cfg.SessionDir) != "" {
		expanded, err := expandTilde(cfg.SessionDir)
		if err != nil {
			return AppHome{}, fmt.Errorf("resolve session dir %q: %w", cfg.SessionDir, err)
		}
		sessionDir = expanded
	}

	cacheDir := filepath.Join(rootDir, "cache")
	if strings.TrimSpace(cfg.CacheDir) != "" {
		expanded, err := expandTilde(cfg.CacheDir)
		if err != nil {
			return AppHome{}, fmt.Errorf("resolve cache dir %q: %w", cfg.CacheDir, err)
		}
		cacheDir = expanded
	}

	return AppHome{
		AppName:      appName,
		RootDir:      rootDir,
		AgentDir:     agentDir,
		SessionDir:   sessionDir,
		CacheDir:     cacheDir,
		InheritedPiG: inherited,
	}, nil
}

// EnsureDirs creates RootDir, AgentDir, SessionDir, and CacheDir with 0700
// permissions so credentials (auth.json) and transcripts remain user-private.
func (h AppHome) EnsureDirs() error {
	for _, dir := range []string{h.RootDir, h.AgentDir, h.SessionDir, h.CacheDir} {
		if dir == "" {
			continue
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create app home dir %q: %w", dir, err)
		}
	}
	return nil
}

// Env returns child-process environment overrides (`PIG_HOME`,
// `PIG_CODING_AGENT_DIR`) scoped strictly to this AppHome so subprocess
// harnesses run isolated from `~/.pig` without mutating the parent environment.
func (h AppHome) Env() []string {
	var env []string
	if h.RootDir != "" {
		env = append(env, "PIG_HOME="+h.RootDir)
	}
	if h.AgentDir != "" {
		env = append(env, "PIG_CODING_AGENT_DIR="+h.AgentDir)
	}
	return env
}

// SessionSummary describes a persisted Pi/PiG JSONL session file discovered
// under AppHome.SessionDir for rendering Desktop/Web session sidebars.
type SessionSummary struct {
	ID           string    `json:"id"`
	Name         string    `json:"name,omitempty"`
	Path         string    `json:"path"`
	CWD          string    `json:"cwd,omitempty"`
	CreatedAt    time.Time `json:"created_at,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
	MessageCount int       `json:"message_count"`
	SizeBytes    int64     `json:"size_bytes"`
}

// ListSessions scans sessionDir recursively for persisted `.jsonl` session
// files and returns metadata summaries sorted newest-first by UpdatedAt.
func ListSessions(sessionDir string) ([]SessionSummary, error) {
	if strings.TrimSpace(sessionDir) == "" {
		return nil, nil
	}
	if _, err := os.Stat(sessionDir); os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("stat session dir %q: %w", sessionDir, err)
	}

	var out []SessionSummary
	err := filepath.WalkDir(sessionDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(strings.ToLower(d.Name()), ".jsonl") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		sum := summarizeSessionFile(path, info)
		out = append(out, sum)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk session dir %q: %w", sessionDir, err)
	}

	slices.SortFunc(out, func(a, b SessionSummary) int {
		if c := b.UpdatedAt.Compare(a.UpdatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.Path, b.Path)
	})
	return out, nil
}

func summarizeSessionFile(path string, info fs.FileInfo) SessionSummary {
	sum := SessionSummary{
		ID:        strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)),
		Path:      path,
		UpdatedAt: info.ModTime().UTC(),
		SizeBytes: info.Size(),
	}

	f, err := os.Open(path)
	if err != nil {
		return sum
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec struct {
			Type      string `json:"type"`
			ID        string `json:"id"`
			CWD       string `json:"cwd"`
			Name      string `json:"name"`
			Timestamp string `json:"timestamp"`
		}
		if json.Unmarshal([]byte(line), &rec) != nil {
			continue
		}
		switch rec.Type {
		case "session":
			if rec.ID != "" {
				sum.ID = rec.ID
			}
			if rec.CWD != "" {
				sum.CWD = rec.CWD
			}
			if ts, err := time.Parse(time.RFC3339Nano, rec.Timestamp); err == nil {
				sum.CreatedAt = ts.UTC()
			}
		case "session_info":
			if rec.Name != "" {
				sum.Name = rec.Name
			}
		case "message":
			sum.MessageCount++
		}
	}
	return sum
}

func expandTilde(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		if p == "~" {
			return home, nil
		}
		return filepath.Join(home, p[2:]), nil
	}
	return p, nil
}

func sanitizeEnvPrefix(appName string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(appName) {
		switch {
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	res := strings.Trim(b.String(), "_")
	if res == "" {
		return "PIPEGO"
	}
	return res
}
