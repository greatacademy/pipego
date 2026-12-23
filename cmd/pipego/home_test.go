package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/smartturn"
)

func TestResolveHomePrecedenceAndTildeExpansion(t *testing.T) {
	// 1. Default ~/.pipego when PIPEGO_HOME and XDG_CONFIG_HOME are unset.
	t.Setenv(EnvPipeGoHome, "")
	t.Setenv("XDG_CONFIG_HOME", "")

	userHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	defHome, err := ResolveHome("")
	if err != nil {
		t.Fatalf("ResolveHome default: %v", err)
	}
	wantDefault := filepath.Join(userHome, ".pipego")
	if defHome.Root != wantDefault || defHome.Source != "default" {
		t.Fatalf("default home = %+v, want root=%q source=default", defHome, wantDefault)
	}

	// 2. XDG_CONFIG_HOME fallback -> $XDG_CONFIG_HOME/pipego.
	xdgDir := filepath.Join(t.TempDir(), "xdg-cfg")
	t.Setenv("XDG_CONFIG_HOME", xdgDir)
	xdgHome, err := ResolveHome("")
	if err != nil {
		t.Fatalf("ResolveHome xdg: %v", err)
	}
	wantXDG := filepath.Join(xdgDir, "pipego")
	if xdgHome.Root != wantXDG || xdgHome.Source != "xdg" {
		t.Fatalf("xdg home = %+v, want root=%q source=xdg", xdgHome, wantXDG)
	}
	if xdgHome.Exists() {
		t.Fatalf("ResolveHome must not create directory %q", xdgHome.Root)
	}

	// 3. PIPEGO_HOME overrides XDG_CONFIG_HOME.
	envDir := filepath.Join(t.TempDir(), "env-pipego-home")
	t.Setenv(EnvPipeGoHome, envDir)
	envHome, err := ResolveHome("")
	if err != nil {
		t.Fatalf("ResolveHome env: %v", err)
	}
	if envHome.Root != envDir || envHome.Source != "env" {
		t.Fatalf("env home = %+v, want root=%q source=env", envHome, envDir)
	}
	if envHome.Exists() {
		t.Fatalf("ResolveHome must not create directory %q", envHome.Root)
	}

	// Verify 5-bucket layout paths.
	if envHome.ModelsDir != filepath.Join(envDir, "models") ||
		envHome.NativeLibDir != filepath.Join(envDir, "models", "lib") ||
		envHome.CacheDir != filepath.Join(envDir, "cache") ||
		envHome.DataDir != filepath.Join(envDir, "data") ||
		envHome.RecordingsDir != filepath.Join(envDir, "data", "recordings") ||
		envHome.UploadsDir != filepath.Join(envDir, "data", "uploads") ||
		envHome.EvalsDir != filepath.Join(envDir, "data", "evals") ||
		envHome.AgentDir != filepath.Join(envDir, "agent") ||
		envHome.SessionsDir != filepath.Join(envDir, "agent", "sessions") {
		t.Fatalf("unexpected 5-bucket layout: %+v", envHome)
	}

	// 4. --home flag overrides PIPEGO_HOME and supports ~ expansion.
	flagHome, err := ResolveHome("~/pipego-flag-override")
	if err != nil {
		t.Fatalf("ResolveHome flag: %v", err)
	}
	wantFlag := filepath.Join(userHome, "pipego-flag-override")
	if flagHome.Root != wantFlag || flagHome.Source != "flag" {
		t.Fatalf("flag home = %+v, want root=%q source=flag", flagHome, wantFlag)
	}
}

func TestReadOnlyCommandsDoNotCreateHomeDir(t *testing.T) {
	nonExistent := filepath.Join(t.TempDir(), "should-not-be-created")
	t.Setenv(EnvPipeGoHome, nonExistent)

	commands := [][]string{
		{"version"},
		{"version", "--json"},
		{"list"},
		{"list", "llm", "--json"},
		{"list", "harness", "--json"},
		{"eval", "smoke"},
		{"agent", "sessions"},
		{"agent", "sessions", "--json"},
	}

	for _, args := range commands {
		var out bytes.Buffer
		cmd := newRootCmd()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		if err := cmd.Execute(); err != nil {
			t.Fatalf("command %v failed: %v\noutput: %s", args, err, out.String())
		}
		if _, err := os.Stat(nonExistent); !os.IsNotExist(err) {
			t.Fatalf("read-only command %v unexpectedly created PIPEGO_HOME %q (stat err=%v)", args, nonExistent, err)
		}
	}
}

func TestLayeredConfigGlobalProjectEnvAndFlags(t *testing.T) {
	homeRoot := filepath.Join(t.TempDir(), "pipego-home")
	if err := os.MkdirAll(homeRoot, 0o700); err != nil {
		t.Fatalf("mkdir home: %v", err)
	}
	globalYAML := `addr: ":9001"
transport: webrtc
stt: deepgram
llm: openai
tts: cartesia
vad_enabled: true
record_dir: auto
uploads_dir: auto
`
	if err := os.WriteFile(filepath.Join(homeRoot, "config.yaml"), []byte(globalYAML), 0o600); err != nil {
		t.Fatalf("write global config: %v", err)
	}

	projectPath := filepath.Join(t.TempDir(), "bot.yaml")
	projectYAML := `addr: ":9002"
llm: anthropic
smartturn_enabled: true
`
	if err := os.WriteFile(projectPath, []byte(projectYAML), 0o600); err != nil {
		t.Fatalf("write project config: %v", err)
	}

	t.Setenv(EnvPipeGoHome, homeRoot)
	t.Setenv("PIPEGO_TTS", "elevenlabs")

	home, err := ResolveHome("")
	if err != nil {
		t.Fatalf("ResolveHome: %v", err)
	}
	cfg, err := LoadBotConfigWithOptions(projectPath, LoadConfigOptions{Home: home})
	if err != nil {
		t.Fatalf("LoadBotConfigWithOptions: %v", err)
	}
	if cfg.Addr != ":9002" {
		t.Fatalf("Addr = %q, want :9002 (project overrides global)", cfg.Addr)
	}
	if cfg.Transport != "webrtc" || cfg.STT != "deepgram" || !cfg.VADEnabled {
		t.Fatalf("expected global config fields to carry through, got %+v", cfg)
	}
	if cfg.LLM != "anthropic" || !cfg.SmartTurnEnabled {
		t.Fatalf("expected project config overrides, got %+v", cfg)
	}
	if cfg.TTS != "elevenlabs" {
		t.Fatalf("TTS = %q, want elevenlabs (env overrides global)", cfg.TTS)
	}
	if cfg.RecordDir != home.RecordingsDir {
		t.Fatalf("RecordDir = %q, want %q", cfg.RecordDir, home.RecordingsDir)
	}
	if cfg.UploadsDir != home.UploadsDir {
		t.Fatalf("UploadsDir = %q, want %q", cfg.UploadsDir, home.UploadsDir)
	}

	// Verify NoGlobalConfig option skips $PIPEGO_HOME/config.yaml.
	cfgNoGlobal, err := LoadBotConfigWithOptions(projectPath, LoadConfigOptions{
		Home:           home,
		NoGlobalConfig: true,
	})
	if err != nil {
		t.Fatalf("LoadBotConfigWithOptions(NoGlobalConfig): %v", err)
	}
	if cfgNoGlobal.STT != "none" || cfgNoGlobal.VADEnabled || cfgNoGlobal.RecordDir != "" || cfgNoGlobal.UploadsDir != "" {
		t.Fatalf("expected global config to be skipped, got %+v", cfgNoGlobal)
	}

	// Verify PIPEGO_NO_GLOBAL_CONFIG=1 skips global config via LoadBotConfig().
	t.Setenv(EnvNoGlobalConfig, "1")
	cfgEnvNoGlobal, err := LoadBotConfig(projectPath)
	if err != nil {
		t.Fatalf("LoadBotConfig with PIPEGO_NO_GLOBAL_CONFIG=1: %v", err)
	}
	if cfgEnvNoGlobal.STT != "none" || cfgEnvNoGlobal.RecordDir != "" {
		t.Fatalf("expected PIPEGO_NO_GLOBAL_CONFIG=1 to skip global config, got %+v", cfgEnvNoGlobal)
	}
	t.Setenv(EnvNoGlobalConfig, "")

	// Verify CLI flags layer on top of env/project/global, including --home, --record, --uploads, --record=false.
	var resolved BotConfig
	root := newRootCmd()
	probe := &cobra.Command{Use: "probe"}
	resolve := bindBotFlags(probe)
	probe.RunE = func(cmd *cobra.Command, _ []string) error {
		var rErr error
		resolved, rErr = resolve(cmd)
		return rErr
	}
	root.AddCommand(probe)

	overrideHome := filepath.Join(t.TempDir(), "flag-home")
	root.SetArgs([]string{
		"--home", overrideHome,
		"--no-global-config",
		"probe",
		"--config", projectPath,
		"--tts", "openai",
		"--record",
		"--uploads",
	})
	if err := root.Execute(); err != nil {
		t.Fatalf("probe command failed: %v", err)
	}
	if resolved.TTS != "openai" {
		t.Fatalf("CLI flag --tts = %q, want openai", resolved.TTS)
	}
	if resolved.RecordDir != filepath.Join(overrideHome, "data", "recordings") {
		t.Fatalf("RecordDir with --record = %q, want %q", resolved.RecordDir, filepath.Join(overrideHome, "data", "recordings"))
	}
	if resolved.UploadsDir != filepath.Join(overrideHome, "data", "uploads") {
		t.Fatalf("UploadsDir with --uploads = %q, want %q", resolved.UploadsDir, filepath.Join(overrideHome, "data", "uploads"))
	}

	// Verify --record=false overrides global record_dir: auto.
	root2 := newRootCmd()
	probe2 := &cobra.Command{Use: "probe"}
	resolve2 := bindBotFlags(probe2)
	probe2.RunE = func(cmd *cobra.Command, _ []string) error {
		var rErr error
		resolved, rErr = resolve2(cmd)
		return rErr
	}
	root2.AddCommand(probe2)
	root2.SetArgs([]string{"probe", "--record=false", "--uploads=false"})
	if err := root2.Execute(); err != nil {
		t.Fatalf("probe2 failed: %v", err)
	}
	if resolved.RecordDir != "" || resolved.UploadsDir != "" {
		t.Fatalf("expected --record=false --uploads=false to clear dirs, got record=%q uploads=%q", resolved.RecordDir, resolved.UploadsDir)
	}
}

func TestEvalRunSaveReportsAutoCreatesEvalsDirLazily(t *testing.T) {
	lazyHome := filepath.Join(t.TempDir(), "lazy-eval-home")
	scenarioPath := filepath.Join(t.TempDir(), "smoke.yaml")
	if err := os.WriteFile(scenarioPath, []byte(`scenarios:
  - name: auto-save
    turns:
      - user_text: "ping"
        assertions:
          - contains: "Ack: ping"
`), 0o600); err != nil {
		t.Fatalf("write scenario: %v", err)
	}

	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", lazyHome, "eval", "run", "--save-reports", "auto", scenarioPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("eval run --save-reports auto failed: %v\n%s", err, out.String())
	}

	reportFile := filepath.Join(lazyHome, "data", "evals", "auto-save.report.json")
	if _, err := os.Stat(reportFile); err != nil {
		t.Fatalf("expected report at %q: %v", reportFile, err)
	}
}

func TestModelAndNativeLibAutoDiscoveryAndDoctorJSON(t *testing.T) {
	homeRoot := filepath.Join(t.TempDir(), "discovered-home")
	modelsDir := filepath.Join(homeRoot, "models")
	libDir := filepath.Join(modelsDir, "lib")
	if err := os.MkdirAll(libDir, 0o700); err != nil {
		t.Fatalf("mkdir libDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeRoot, "config.yaml"), []byte("addr: \":7860\"\n"), 0o600); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}
	modelPath := filepath.Join(modelsDir, smartTurnModelFileName)
	if err := os.WriteFile(modelPath, []byte("fake-onnx"), 0o600); err != nil {
		t.Fatalf("write fake onnx: %v", err)
	}

	ext := filepath.Ext(platformLibCandidates("libpipego_moq")[0])
	moqLib := filepath.Join(libDir, "libpipego_moq"+ext)
	dailyCoreLib := filepath.Join(libDir, "libdaily_core"+ext)
	for _, p := range []string{moqLib, dailyCoreLib} {
		if err := os.WriteFile(p, []byte("stub"), 0o600); err != nil {
			t.Fatalf("write %q: %v", p, err)
		}
	}

	home, err := ResolveHome(homeRoot)
	if err != nil {
		t.Fatalf("ResolveHome: %v", err)
	}
	if got := home.DiscoverSmartTurnModel(); got != modelPath {
		t.Fatalf("DiscoverSmartTurnModel = %q, want %q", got, modelPath)
	}
	if got := home.DiscoverNativeLib("libpipego_moq"); got != moqLib {
		t.Fatalf("DiscoverNativeLib(moq) = %q, want %q", got, moqLib)
	}
	libs := home.DetectedNativeLibs()
	if libs["moq"] != moqLib || libs["daily_core"] != dailyCoreLib {
		t.Fatalf("unexpected DetectedNativeLibs: %+v", libs)
	}

	// Verify SmartTurnOptions respects explicit env overrides.
	t.Setenv(smartturn.EnvLibraryPath, "")
	t.Setenv(smartturn.EnvModelPath, "")
	t.Setenv(smartturn.EnvCacheDir, "")
	if opts := home.SmartTurnOptions(false); len(opts) != 1 {
		t.Fatalf("expected 1 read-only SmartTurn option (model path), got %d", len(opts))
	}
	if opts := home.SmartTurnOptions(true); len(opts) != 2 {
		t.Fatalf("expected 2 writable SmartTurn options (model + cache), got %d", len(opts))
	}
	t.Setenv(smartturn.EnvModelPath, "/explicit/model.onnx")
	if opts := home.SmartTurnOptions(false); len(opts) != 0 {
		t.Fatalf("expected explicit env var to suppress auto-discovered model option, got %d", len(opts))
	}

	// Verify `pipego --home <homeRoot> doctor --json` surfaces pipego-home diagnostics.
	t.Setenv(smartturn.EnvModelPath, "")
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", homeRoot, "doctor", "--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("doctor --json failed: %v", err)
	}
	var checks []doctorCheck
	if err := json.Unmarshal(out.Bytes(), &checks); err != nil {
		t.Fatalf("unmarshal doctor json: %v\nraw: %s", err, out.String())
	}
	var homeCheck, agentCheck, smartTurnCheck *doctorCheck
	for i := range checks {
		switch checks[i].Name {
		case "pipego-home":
			homeCheck = &checks[i]
		case "agent-harness":
			agentCheck = &checks[i]
		case "smartturn-v3.2":
			smartTurnCheck = &checks[i]
		}
	}
	if homeCheck == nil {
		t.Fatalf("missing pipego-home check in doctor output: %+v", checks)
	}
	if agentCheck == nil || !strings.Contains(agentCheck.Detail, filepath.Join(homeRoot, "agent")) {
		t.Fatalf("unexpected agent-harness check in doctor output: %+v", agentCheck)
	}
	if smartTurnCheck != nil && strings.Contains(smartTurnCheck.Detail, "loaded ") && !strings.Contains(smartTurnCheck.Detail, homeRoot) {
		t.Fatalf("expected doctor SmartTurn cache under PIPEGO_HOME %q, got %q", homeRoot, smartTurnCheck.Detail)
	}
	for _, wantSub := range []string{
		homeRoot,
		"source=flag",
		"exists=true",
		"config=config.yaml",
		"models=" + smartTurnModelFileName,
		"native_libs=daily_core,moq",
	} {
		if !strings.Contains(homeCheck.Detail, wantSub) {
			t.Fatalf("pipego-home detail %q missing %q", homeCheck.Detail, wantSub)
		}
	}
}
