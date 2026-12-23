package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/greatacademy/pipego/eval"
	"github.com/greatacademy/pipego/pipeline"
)

type evalRunOpts struct {
	botURL         string
	scenarioFilter string
	concurrency    int
	outFile        string
	saveReportsDir string
	format         string
}

func newEvalCmd() *cobra.Command {
	var directOpts evalRunOpts
	cmd := &cobra.Command{
		Use:   "eval [scenario.yaml]",
		Short: "Run, suite-orchestrate, or offline-judge behavioral voice agent evaluations",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return cmd.Help()
			}
			return executeEvalRun(cmd, args[0], directOpts)
		},
	}
	bindEvalRunFlags(cmd, &directOpts)

	cmd.AddCommand(newEvalRunCmd())
	cmd.AddCommand(newEvalSuiteCmd())
	cmd.AddCommand(newEvalJudgeCmd())
	cmd.AddCommand(newEvalSmokeCmd("smoke"))
	return cmd
}

func bindEvalRunFlags(cmd *cobra.Command, opts *evalRunOpts) {
	cmd.Flags().StringVar(&opts.botURL, "bot-url", "", "Remote RTVI WebSocket bot URL (e.g. ws://localhost:7860/ws)")
	cmd.Flags().StringVarP(&opts.scenarioFilter, "scenario", "s", "", "Filter scenarios by substring match on name")
	cmd.Flags().IntVarP(&opts.concurrency, "concurrency", "j", 4, "Maximum concurrent scenarios")
	cmd.Flags().StringVarP(&opts.outFile, "output", "o", "", "Write JSONL report to file instead of stdout")
	cmd.Flags().StringVar(&opts.saveReportsDir, "save-reports", "", "Directory to save per-scenario JSON reports (or \"auto\" for $PIPEGO_HOME/data/evals)")
	cmd.Flags().StringVar(&opts.format, "format", "jsonl", "Output format: jsonl or table")
}

func newEvalRunCmd() *cobra.Command {
	var opts evalRunOpts
	cmd := &cobra.Command{
		Use:   "run <scenario.yaml>",
		Short: "Run behavioral evaluation scenarios locally or against a remote RTVI WebSocket bot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeEvalRun(cmd, args[0], opts)
		},
	}
	bindEvalRunFlags(cmd, &opts)
	return cmd
}

func newEvalSmokeCmd(use string) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: "Run a built-in self-test behavioral evaluation scenario",
		RunE: func(cmd *cobra.Command, _ []string) error {
			report, err := eval.RunScenario(cmd.Context(), eval.Scenario{
				Name: "smoke",
				Turns: []eval.Turn{{
					UserText:   "hello pipego",
					Assertions: []eval.Assertion{{Contains: "Ack: hello pipego"}},
				}},
			}, newEchoBotProcessor())
			if err != nil {
				return err
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			return enc.Encode(report)
		},
	}
}

func filterScenarios(scenarios []eval.Scenario, pattern string) []eval.Scenario {
	if strings.TrimSpace(pattern) == "" {
		return scenarios
	}
	low := strings.ToLower(strings.TrimSpace(pattern))
	var out []eval.Scenario
	for _, sc := range scenarios {
		if strings.Contains(strings.ToLower(sc.Name), low) {
			out = append(out, sc)
		}
	}
	return out
}

func executeEvalRun(cmd *cobra.Command, scenarioFile string, opts evalRunOpts) error {
	scenarios, err := eval.LoadScenariosFile(scenarioFile)
	if err != nil {
		return err
	}
	scenarios = filterScenarios(scenarios, opts.scenarioFilter)
	if len(scenarios) == 0 {
		return fmt.Errorf("no scenarios matched filter %q in %s", opts.scenarioFilter, scenarioFile)
	}
	reports, err := runScenariosBatch(cmd.Context(), scenarios, opts.botURL, opts.concurrency)
	if err != nil {
		return err
	}
	if opts.saveReportsDir != "" {
		home, _, err := resolveCmdHome(cmd)
		if err != nil {
			return err
		}
		targetDir := home.ResolveAutoPath(opts.saveReportsDir, home.EvalsDir)
		if err := saveReportsToDir(targetDir, reports); err != nil {
			return err
		}
	}
	return writeEvalOutput(cmd.OutOrStdout(), reports, opts.outFile, opts.format)
}

func runScenariosBatch(ctx context.Context, scenarios []eval.Scenario, botURL string, concurrency int) ([]*eval.Report, error) {
	if concurrency <= 0 {
		concurrency = 4
	}
	if botURL == "" {
		sr, err := eval.RunSuite(ctx, scenarios, concurrency, func(_ eval.Scenario) []pipeline.Processor {
			return []pipeline.Processor{newEchoBotProcessor()}
		})
		if err != nil {
			return nil, err
		}
		return sr.Reports, nil
	}

	reports := make([]*eval.Report, len(scenarios))
	errs := make([]error, len(scenarios))
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for i, sc := range scenarios {
		wg.Add(1)
		go func(idx int, scenario eval.Scenario) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			reports[idx], errs[idx] = eval.RunRemoteWebSocketScenario(ctx, botURL, scenario)
		}(i, sc)
	}
	wg.Wait()
	for _, rerr := range errs {
		if rerr != nil {
			return nil, rerr
		}
	}
	return reports, nil
}

func saveReportsToDir(dir string, reports []*eval.Report) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for i, r := range reports {
		if r == nil {
			continue
		}
		safe := strings.NewReplacer("/", "_", " ", "_", ":", "_").Replace(r.Scenario)
		if safe == "" {
			safe = fmt.Sprintf("scenario-%d", i+1)
		}
		raw, err := json.MarshalIndent(r, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, safe+".report.json"), raw, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func writeEvalOutput(stdout io.Writer, reports []*eval.Report, outFile, format string) error {
	w := stdout
	if outFile != "" {
		f, err := os.Create(outFile)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		w = f
	}

	if strings.EqualFold(strings.TrimSpace(format), "table") {
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "SCENARIO\tSTATUS\tTURNS\tDURATION")
		passed := 0
		for _, r := range reports {
			if r == nil {
				continue
			}
			st := "FAIL"
			if r.Passed {
				st = "PASS"
				passed++
			}
			var totalLat time.Duration
			for _, tr := range r.Turns {
				totalLat += tr.Latency
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", r.Scenario, st, len(r.Turns), totalLat.Round(time.Millisecond))
		}
		_, _ = fmt.Fprintf(tw, "\nSUMMARY:\t%d/%d passed\t\t\n", passed, len(reports))
		if err := tw.Flush(); err != nil {
			return err
		}
	} else {
		if err := eval.WriteJSONL(w, reports); err != nil {
			return err
		}
	}

	for _, r := range reports {
		if r != nil && !r.Passed {
			return fmt.Errorf("scenario %q failed", r.Scenario)
		}
	}
	return nil
}

// SuiteManifest describes a release-eval suite spanning multiple bots and scenario files
// (mirroring Pipecat's `pipecat eval suite manifest.yaml`).
type SuiteManifest struct {
	Bots      []SuiteBot `yaml:"bots"`
	Scenarios []string   `yaml:"scenarios"`
}

// SuiteBot configures one bot target inside a SuiteManifest.
type SuiteBot struct {
	Name              string   `yaml:"name"`
	Command           string   `yaml:"command"`
	Args              []string `yaml:"args"`
	URL               string   `yaml:"url"`
	HealthURL         string   `yaml:"health_url"`
	StartupTimeoutSec int      `yaml:"startup_timeout_sec"`
}

func newEvalSuiteCmd() *cobra.Command {
	var botPattern, scenarioPattern, outFile, format string
	var concurrency int

	cmd := &cobra.Command{
		Use:   "suite <manifest.yaml>",
		Short: "Run a multi-bot evaluation suite from a YAML manifest (spawning local bots as needed)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(args[0])
			if err != nil {
				return fmt.Errorf("read manifest %q: %w", args[0], err)
			}
			var manifest SuiteManifest
			if err := yaml.Unmarshal(raw, &manifest); err != nil {
				return fmt.Errorf("parse manifest %q: %w", args[0], err)
			}
			baseDir := filepath.Dir(args[0])

			var allScenarios []eval.Scenario
			for _, rel := range manifest.Scenarios {
				p := rel
				if !filepath.IsAbs(p) {
					p = filepath.Join(baseDir, p)
				}
				loaded, err := eval.LoadScenariosFile(p)
				if err != nil {
					return err
				}
				allScenarios = append(allScenarios, loaded...)
			}
			allScenarios = filterScenarios(allScenarios, scenarioPattern)
			if len(allScenarios) == 0 {
				return fmt.Errorf("no scenarios matched in manifest %s", args[0])
			}

			var bots []SuiteBot
			for _, b := range manifest.Bots {
				if botPattern == "" || strings.Contains(strings.ToLower(b.Name), strings.ToLower(botPattern)) {
					bots = append(bots, b)
				}
			}
			if len(bots) == 0 {
				return fmt.Errorf("no bots matched pattern %q", botPattern)
			}

			var allReports []*eval.Report
			for _, b := range bots {
				reports, err := runSuiteBot(cmd.Context(), b, allScenarios, concurrency)
				if err != nil {
					return err
				}
				allReports = append(allReports, reports...)
			}
			return writeEvalOutput(cmd.OutOrStdout(), allReports, outFile, format)
		},
	}

	cmd.Flags().StringVarP(&botPattern, "bot", "p", "", "Filter bots in manifest by substring match")
	cmd.Flags().StringVarP(&scenarioPattern, "scenario", "s", "", "Filter scenarios by substring match")
	cmd.Flags().IntVarP(&concurrency, "concurrency", "j", 4, "Maximum concurrent scenarios per bot")
	cmd.Flags().StringVarP(&outFile, "output", "o", "", "Write JSONL report to file instead of stdout")
	cmd.Flags().StringVar(&format, "format", "table", "Output format: table or jsonl")
	return cmd
}

func runSuiteBot(ctx context.Context, bot SuiteBot, scenarios []eval.Scenario, concurrency int) ([]*eval.Report, error) {
	if bot.Command != "" {
		procCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		c := exec.CommandContext(procCtx, bot.Command, bot.Args...)
		if err := c.Start(); err != nil {
			return nil, fmt.Errorf("spawn bot %q: %w", bot.Name, err)
		}
		defer func() {
			cancel()
			_ = c.Wait()
		}()
		if bot.HealthURL != "" {
			timeout := time.Duration(bot.StartupTimeoutSec) * time.Second
			if timeout <= 0 {
				timeout = 10 * time.Second
			}
			if err := waitHTTPHealthy(ctx, bot.HealthURL, timeout); err != nil {
				return nil, fmt.Errorf("bot %q failed health check %s: %w", bot.Name, bot.HealthURL, err)
			}
		}
	}

	reports, err := runScenariosBatch(ctx, scenarios, bot.URL, concurrency)
	if err != nil {
		return nil, err
	}
	for _, r := range reports {
		if r != nil && bot.Name != "" {
			r.Scenario = bot.Name + "/" + r.Scenario
		}
	}
	return reports, nil
}

func waitHTTPHealthy(ctx context.Context, url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err == nil {
			if resp, rerr := client.Do(req); rerr == nil {
				_ = resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out after %v", timeout)
}

func newEvalJudgeCmd() *cobra.Command {
	var scenarioFilter, outFile, format string
	cmd := &cobra.Command{
		Use:   "judge <scenario.yaml> <report.json...>",
		Short: "Re-evaluate saved eval.Report or SessionReport JSON files offline without running a bot",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			scenarios, err := eval.LoadScenariosFile(args[0])
			if err != nil {
				return err
			}
			scenarios = filterScenarios(scenarios, scenarioFilter)
			if len(scenarios) == 0 {
				return fmt.Errorf("no scenarios matched %q", scenarioFilter)
			}

			var reports []*eval.Report
			for _, path := range args[1:] {
				botTurns, err := loadSavedConversation(path)
				if err != nil {
					return err
				}
				for _, sc := range scenarios {
					reports = append(reports, judgeOffline(sc, filepath.Base(path), botTurns))
				}
			}
			return writeEvalOutput(cmd.OutOrStdout(), reports, outFile, format)
		},
	}

	cmd.Flags().StringVarP(&scenarioFilter, "scenario", "s", "", "Filter scenarios by substring match")
	cmd.Flags().StringVarP(&outFile, "output", "o", "", "Write JSONL report to file instead of stdout")
	cmd.Flags().StringVar(&format, "format", "jsonl", "Output format: jsonl or table")
	return cmd
}

func loadSavedConversation(path string) (botTurns []string, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read saved report %q: %w", path, err)
	}

	// Support both eval.Report (saved by `eval run --save-reports`) and eval.SessionReport (saved by `serve --record-dir`).
	var sr eval.SessionReport
	if err := json.Unmarshal(raw, &sr); err == nil && (len(sr.Conversation) > 0 || len(sr.Events) > 0) {
		for _, c := range sr.Conversation {
			if c.Role == "assistant" {
				botTurns = append(botTurns, c.Text)
			}
		}
		return botTurns, nil
	}

	var er eval.Report
	if err := json.Unmarshal(raw, &er); err != nil {
		return nil, fmt.Errorf("parse saved report %q: %w", path, err)
	}
	for _, tr := range er.Turns {
		botTurns = append(botTurns, tr.BotText)
	}
	return botTurns, nil
}

func judgeOffline(sc eval.Scenario, source string, botTurns []string) *eval.Report {
	rep := &eval.Report{
		Scenario: sc.Name + "@" + source,
		Passed:   true,
	}
	for i, turn := range sc.Turns {
		tr := eval.TurnResult{UserText: turn.UserText, Passed: true}
		if i < len(botTurns) {
			tr.BotText = botTurns[i]
		}
		for _, a := range turn.Assertions {
			if a.Contains != "" && !strings.Contains(strings.ToLower(tr.BotText), strings.ToLower(a.Contains)) {
				tr.Passed = false
				tr.Failures = append(tr.Failures, fmt.Sprintf("expected %q to contain %q", tr.BotText, a.Contains))
			}
			if a.NotContains != "" && strings.Contains(strings.ToLower(tr.BotText), strings.ToLower(a.NotContains)) {
				tr.Passed = false
				tr.Failures = append(tr.Failures, fmt.Sprintf("expected %q not to contain %q", tr.BotText, a.NotContains))
			}
			if a.MatchRegex != "" {
				re, err := regexp.Compile(a.MatchRegex)
				if err != nil || !re.MatchString(tr.BotText) {
					tr.Passed = false
					tr.Failures = append(tr.Failures, fmt.Sprintf("expected %q to match /%s/", tr.BotText, a.MatchRegex))
				}
			}
		}
		if !tr.Passed {
			rep.Passed = false
		}
		rep.Turns = append(rep.Turns, tr)
	}
	return rep
}
