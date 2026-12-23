package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	picoding "github.com/Pi-in-Go/PiG/coding"
	picli "github.com/Pi-in-Go/PiG/coding/cli"
	"github.com/spf13/cobra"

	"github.com/greatacademy/pipego/harness"
	pidur "github.com/greatacademy/pipego/harness/pi/durable"
	piembed "github.com/greatacademy/pipego/harness/pi/embed"
	pirpc "github.com/greatacademy/pipego/harness/pi/rpc"
	"github.com/greatacademy/pipego/rtvi"
)

// runPiCLIMain is indirected so unit tests can verify argument and environment
// wiring for `pipego agent pi` without invoking os.Exit.
var runPiCLIMain = picli.Main

func parseHarnessInterruptPolicy(raw string) (harness.InterruptPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "steer":
		return harness.InterruptSteer, nil
	case "abort":
		return harness.InterruptAbort, nil
	case "follow_up", "followup", "follow-up":
		return harness.InterruptFollowUp, nil
	default:
		return "", fmt.Errorf("unsupported harness interrupt policy %q (choose steer, abort, or follow_up)", raw)
	}
}

func splitHarnessModelSpec(spec string) (provider, model string) {
	spec = strings.TrimSpace(spec)
	if p, m, ok := strings.Cut(spec, "/"); ok {
		return strings.TrimSpace(p), strings.TrimSpace(m)
	}
	return "", spec
}

func agentAppHomeConfig(home PipeGoHome, inherit bool) piembed.AppHomeConfig {
	if inherit {
		return piembed.AppHomeConfig{
			AppName:       "pipego",
			EnvVar:        "PI_HOME",
			InheritPiHome: true,
		}
	}
	return piembed.AppHomeConfig{
		AppName:    "pipego",
		HomeDir:    home.Root,
		AgentDir:   home.AgentDir,
		SessionDir: home.SessionsDir,
		CacheDir:   home.CacheDir,
	}
}

func resolveDurableStorage(appHome piembed.AppHome, storeStr, pathOverride string, ephemeral bool) (pidur.StorageKind, string) {
	kind := pidur.StorageKind(strings.ToLower(strings.TrimSpace(storeStr)))
	if ephemeral && kind == "" {
		return pidur.StorageMemory, ""
	}
	if kind == "" {
		kind = pidur.StorageSQLite
	}
	if kind == pidur.StorageMemory {
		return pidur.StorageMemory, ""
	}
	p := strings.TrimSpace(pathOverride)
	if p != "" {
		if expanded, err := expandTilde(p); err == nil {
			p = expanded
		}
		return kind, p
	}
	durableRoot := filepath.Join(appHome.AgentDir, "durable")
	if kind == pidur.StorageJSONL {
		return kind, filepath.Join(durableRoot, "jsonl")
	}
	return kind, filepath.Join(durableRoot, "state.db")
}

func buildHarnessBackend(cfg BotConfig) (harness.Backend, func() error, error) {
	noop := func() error { return nil }
	kind := strings.ToLower(strings.TrimSpace(cfg.Harness))
	switch kind {
	case "", "none":
		return nil, noop, nil
	case "pi-embed", "embed":
		if _, err := parseHarnessInterruptPolicy(cfg.HarnessInterruptPolicy); err != nil {
			return nil, noop, err
		}
		if m := strings.ToLower(strings.TrimSpace(cfg.HarnessMode)); m != "" && m != "inline" && m != "worker" {
			return nil, noop, fmt.Errorf("unsupported harness_mode %q (choose inline or worker)", cfg.HarnessMode)
		}
		homeCfg := agentAppHomeConfig(cfg.Home, cfg.HarnessInheritPiHome)
		b := piembed.NewBackend(piembed.Config{
			Home:             homeCfg,
			DefaultModelSpec: cfg.Model,
		})
		return b, b.Close, nil
	case "pi-durable", "durable":
		if _, err := parseHarnessInterruptPolicy(cfg.HarnessInterruptPolicy); err != nil {
			return nil, noop, err
		}
		if m := strings.ToLower(strings.TrimSpace(cfg.HarnessMode)); m != "" && m != "inline" && m != "worker" {
			return nil, noop, fmt.Errorf("unsupported harness_mode %q (choose inline or worker)", cfg.HarnessMode)
		}
		appHome, err := piembed.ResolveAppHome(agentAppHomeConfig(cfg.Home, cfg.HarnessInheritPiHome))
		if err != nil {
			return nil, noop, err
		}
		storeKind, storePath := resolveDurableStorage(appHome, cfg.HarnessDurableStore, cfg.HarnessDurablePath, cfg.HarnessNoSession)
		if cfg.HarnessNoSession {
			storeKind = pidur.StorageMemory
			storePath = ""
		}
		b := pidur.NewBackend(pidur.Config{
			StorageKind:      storeKind,
			StoragePath:      storePath,
			AgentDir:         appHome.AgentDir,
			DefaultModelSpec: cfg.Model,
			WorkDir:          cfg.HarnessWorkDir,
			ApprovalPolicy:   pidur.ApprovalPolicy(cfg.HarnessApprovalPolicy),
		})
		return b, b.Close, nil
	case "pi-rpc", "rpc":
		if _, err := parseHarnessInterruptPolicy(cfg.HarnessInterruptPolicy); err != nil {
			return nil, noop, err
		}
		if m := strings.ToLower(strings.TrimSpace(cfg.HarnessMode)); m != "" && m != "inline" && m != "worker" {
			return nil, noop, fmt.Errorf("unsupported harness_mode %q (choose inline or worker)", cfg.HarnessMode)
		}
		cmdName := strings.TrimSpace(cfg.HarnessRPCCommand)
		if cmdName == "" {
			cmdName = "pi"
		}
		b := pirpc.NewBackend(pirpc.Config{
			SocketPath: strings.TrimSpace(cfg.HarnessRPCSocket),
			Command:    cmdName,
			SessionDir: cfg.Home.SessionsDir,
		})
		return b, noop, nil
	default:
		return nil, noop, fmt.Errorf("unsupported harness %q (choose none, pi-embed, pi-durable, or pi-rpc)", cfg.Harness)
	}
}

func openHarnessSession(ctx context.Context, backend harness.Backend, cfg BotConfig) (harness.Session, error) {
	provider, model := splitHarnessModelSpec(cfg.Model)
	workDir := strings.TrimSpace(cfg.HarnessWorkDir)
	if workDir != "" {
		if expanded, err := expandTilde(workDir); err == nil {
			workDir = expanded
		}
	}
	return backend.Open(ctx, harness.SessionOptions{
		WorkDir:       workDir,
		Provider:      provider,
		Model:         model,
		SystemPrompt:  cfg.SystemPrompt,
		ThinkingLevel: cfg.HarnessThinkingLevel,
		NoSession:     cfg.HarnessNoSession,
	})
}

func attachHarnessRTVIBridge(rp *rtvi.Processor, sess harness.Session) {
	var opts []harness.RTVIBridgeOption
	switch s := sess.(type) {
	case *piembed.Session:
		opts = append(opts, harness.WithSessionLister(s.ListSessions))
	case *pidur.Session:
		opts = append(opts, harness.WithSessionLister(s.ListSessions))
	}
	harness.NewRTVIBridge(sess, opts...).Attach(rp, nil)
}

func resolveAgentAppHome(cmd *cobra.Command) (piembed.AppHome, bool, error) {
	home, _, err := resolveCmdHome(cmd)
	if err != nil {
		return piembed.AppHome{}, false, err
	}
	inherit := envBoolTrue("PIPEGO_HARNESS_INHERIT_PI_HOME")
	if cmd != nil {
		if f := cmd.Flags().Lookup("inherit-pi-home"); f != nil && f.Changed {
			if b, bErr := cmd.Flags().GetBool("inherit-pi-home"); bErr == nil {
				inherit = b
			}
		} else if p := cmd.Parent(); p != nil {
			if pf := p.PersistentFlags().Lookup("inherit-pi-home"); pf != nil && pf.Changed {
				if b, bErr := p.PersistentFlags().GetBool("inherit-pi-home"); bErr == nil {
					inherit = b
				}
			}
		}
	}
	appHome, err := piembed.ResolveAppHome(agentAppHomeConfig(home, inherit))
	return appHome, inherit, err
}

func newAgentModelRuntime(ctx context.Context, appHome piembed.AppHome, refresh bool) (*picoding.ModelRuntime, error) {
	authPath := filepath.Join(appHome.AgentDir, "auth.json")
	modelsPath := filepath.Join(appHome.AgentDir, "models.json")
	modelsPathPtr := &modelsPath
	return picoding.CreateModelRuntime(ctx, picoding.CreateModelRuntimeOptions{
		AuthPath:        authPath,
		ModelsPath:      &modelsPathPtr,
		ModelsStorePath: filepath.Join(appHome.AgentDir, "models-store.json"),
		RefreshOnCreate: &refresh,
	})
}

type writerAuthOutput struct {
	out io.Writer
	err io.Writer
}

func (w writerAuthOutput) Write(line string) { _, _ = fmt.Fprintln(w.out, line) }
func (w writerAuthOutput) Error(line string) { _, _ = fmt.Fprintln(w.err, line) }

func newAgentCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "Manage embedded Pi agent credentials, sessions, durable approvals, and Pi CLI passthrough",
	}
	cmd.PersistentFlags().Bool("inherit-pi-home", false, "Use ~/.pi ($PI_HOME) instead of $PIPEGO_HOME/agent (also PIPEGO_HARNESS_INHERIT_PI_HOME=1)")

	cmd.AddCommand(newAgentLoginCmd())
	cmd.AddCommand(newAgentLogoutCmd())
	cmd.AddCommand(newAgentAuthCmd())
	cmd.AddCommand(newAgentSessionsCmd())
	cmd.AddCommand(newAgentApprovalsCmd())
	cmd.AddCommand(newAgentResolveApprovalCmd("approve", true))
	cmd.AddCommand(newAgentResolveApprovalCmd("deny", false))
	cmd.AddCommand(newAgentPiPassthroughCmd())
	return cmd
}

func newAgentLoginCmd() *cobra.Command {
	var apiKey, noBrowser bool
	cmd := &cobra.Command{
		Use:   "login <provider>",
		Short: "Authenticate an embedded Pi model provider (OAuth or API key) into $PIPEGO_HOME/agent/auth.json",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			if err := appHome.EnsureDirs(); err != nil {
				return err
			}

			ctx, cancel := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer cancel()

			rt, err := newAgentModelRuntime(ctx, appHome, false)
			if err != nil {
				return fmt.Errorf("init pi model runtime: %w", err)
			}
			defer func() {
				settleCtx, settleCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer settleCancel()
				_ = rt.SettleCredentialWrites(settleCtx)
				rt.Close()
			}()

			loginArgs := []string{args[0]}
			if apiKey {
				loginArgs = append(loginArgs, "--api-key")
			}
			if noBrowser {
				loginArgs = append(loginArgs, "--no-browser")
			}
			cwd, _ := os.Getwd()
			term := picli.CreateProcessLoginTerminal(cancel)
			code := picli.RunAuthLogin(ctx, loginArgs, picli.AuthLoginOptions{
				ModelRuntime: rt,
				Terminal:     term,
				AgentDir:     appHome.AgentDir,
				CWD:          cwd,
			})
			if code != 0 {
				return fmt.Errorf("agent login exited with code %d", code)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&apiKey, "api-key", false, "Prompt for an API key instead of OAuth sign-in")
	cmd.Flags().BoolVar(&noBrowser, "no-browser", false, "Print sign-in URL instead of automatically opening a browser")
	return cmd
}

func newAgentLogoutCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "logout <provider>",
		Short: "Remove stored credentials for a provider from $PIPEGO_HOME/agent/auth.json",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			rt, err := newAgentModelRuntime(cmd.Context(), appHome, false)
			if err != nil {
				return fmt.Errorf("init pi model runtime: %w", err)
			}
			defer func() {
				settleCtx, settleCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer settleCancel()
				_ = rt.SettleCredentialWrites(settleCtx)
				rt.Close()
			}()

			code := picli.RunAuthLogout(cmd.Context(), args, picli.AuthLogoutOptions{
				ModelRuntime: rt,
				Terminal:     writerAuthOutput{out: cmd.OutOrStdout(), err: cmd.ErrOrStderr()},
			})
			if code != 0 {
				return fmt.Errorf("agent logout exited with code %d", code)
			}
			return nil
		},
	}
	return cmd
}

type agentAuthEntry struct {
	ProviderID string `json:"provider_id"`
	Name       string `json:"name,omitempty"`
	Status     string `json:"status"`
	AuthType   string `json:"auth_type,omitempty"`
	Stored     bool   `json:"stored"`
}

func newAgentAuthCmd() *cobra.Command {
	var asJSON, allProviders bool
	cmd := &cobra.Command{
		Use:   "auth",
		Short: "Inspect configured and stored Pi provider credentials under $PIPEGO_HOME/agent",
		RunE: func(cmd *cobra.Command, _ []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			rt, err := newAgentModelRuntime(cmd.Context(), appHome, false)
			if err != nil {
				return fmt.Errorf("init pi model runtime: %w", err)
			}
			defer rt.Close()

			stored, err := rt.ListCredentials(cmd.Context())
			if err != nil {
				return fmt.Errorf("list credentials: %w", err)
			}
			storedByID := make(map[string]string, len(stored))
			for _, cred := range stored {
				storedByID[cred.ProviderID] = string(cred.Type)
			}

			seen := make(map[string]struct{})
			var entries []agentAuthEntry
			for _, p := range rt.GetProviders() {
				seen[p.ID] = struct{}{}
				authType, isStored := storedByID[p.ID]
				status := "not_configured"
				if chk, cErr := rt.CheckAuth(cmd.Context(), p.ID); cErr == nil && chk != nil {
					status = "ready"
					if authType == "" {
						authType = string(chk.Type)
					}
				}
				if !allProviders && status != "ready" && !isStored {
					continue
				}
				entries = append(entries, agentAuthEntry{
					ProviderID: p.ID,
					Name:       p.Name,
					Status:     status,
					AuthType:   authType,
					Stored:     isStored,
				})
			}
			for _, cred := range stored {
				if _, ok := seen[cred.ProviderID]; ok {
					continue
				}
				entries = append(entries, agentAuthEntry{
					ProviderID: cred.ProviderID,
					Status:     "ready",
					AuthType:   string(cred.Type),
					Stored:     true,
				})
			}
			slices.SortFunc(entries, func(a, b agentAuthEntry) int {
				return strings.Compare(a.ProviderID, b.ProviderID)
			})
			if entries == nil {
				entries = []agentAuthEntry{}
			}
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(map[string]any{
					"agent_dir": appHome.AgentDir,
					"providers": entries,
				})
			}

			if len(entries) == 0 {
				_, err := fmt.Fprintf(cmd.OutOrStdout(), "No configured agent credentials in %s (run `pipego agent login <provider>` or pass --all)\n", appHome.AgentDir)
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "PROVIDER\tSTATUS\tTYPE\tSTORED")
			for _, e := range entries {
				at := e.AuthType
				if at == "" {
					at = "-"
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%t\n", e.ProviderID, e.Status, at, e.Stored)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output provider auth status as JSON")
	cmd.Flags().BoolVar(&allProviders, "all", false, "Include unconfigured providers")
	return cmd
}

func durableStoreExists(kind pidur.StorageKind, path string) bool {
	if kind == pidur.StorageMemory || strings.TrimSpace(path) == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

func newAgentSessionsCmd() *cobra.Command {
	var asJSON bool
	var source, durableStore, durablePath string
	cmd := &cobra.Command{
		Use:   "sessions",
		Short: "List persisted Pi agent sessions (embed JSONL and/or durable store)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			src := strings.ToLower(strings.TrimSpace(source))
			if src == "" {
				src = "all"
			}
			var sessions []harness.SessionSummary
			if src == "all" || src == "embed" {
				embedSessions, sErr := piembed.ListSessions(appHome.SessionDir)
				if sErr != nil && !errors.Is(sErr, os.ErrNotExist) {
					return sErr
				}
				sessions = append(sessions, embedSessions...)
			}
			if src == "all" || src == "durable" {
				sk, sp := resolveDurableStorage(appHome, durableStore, durablePath, false)
				if durableStoreExists(sk, sp) {
					db := pidur.NewBackend(pidur.Config{
						StorageKind:               sk,
						StoragePath:               sp,
						AgentDir:                  appHome.AgentDir,
						ReadOnly:                  true,
						DisableBuiltinCodingTools: true,
					})
					durSessions, dErr := db.ListConversations(cmd.Context())
					_ = db.Close()
					if dErr != nil {
						return dErr
					}
					sessions = append(sessions, durSessions...)
				}
			}
			if sessions == nil {
				sessions = []harness.SessionSummary{}
			}
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(sessions)
			}
			if len(sessions) == 0 {
				_, err := fmt.Fprintf(cmd.OutOrStdout(), "No agent sessions found in %s\n", appHome.AgentDir)
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "ID\tNAME\tMESSAGES\tCWD\tUPDATED")
			for _, s := range sessions {
				name := s.Name
				if name == "" {
					name = "-"
				}
				updated := "-"
				if !s.UpdatedAt.IsZero() {
					updated = s.UpdatedAt.UTC().Format(time.RFC3339)
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n", s.ID, name, s.MessageCount, s.CWD, updated)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output sessions as JSON")
	cmd.Flags().StringVar(&source, "source", "all", "Session source: all, embed, or durable")
	cmd.Flags().StringVar(&durableStore, "durable-store", "sqlite", "Durable storage kind (sqlite or jsonl)")
	cmd.Flags().StringVar(&durablePath, "durable-path", "", "Override durable storage file/dir path")
	return cmd
}

func newAgentApprovalsCmd() *cobra.Command {
	var asJSON bool
	var durableStore, durablePath string
	cmd := &cobra.Command{
		Use:   "approvals",
		Short: "List pending crash-recoverable tool approvals in the durable store",
		RunE: func(cmd *cobra.Command, _ []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			sk, sp := resolveDurableStorage(appHome, durableStore, durablePath, false)
			pending := []pidur.PendingApproval{}
			if durableStoreExists(sk, sp) {
				db := pidur.NewBackend(pidur.Config{
					StorageKind:               sk,
					StoragePath:               sp,
					AgentDir:                  appHome.AgentDir,
					ReadOnly:                  true,
					DisableBuiltinCodingTools: true,
				})
				items, pErr := db.ListPendingApprovals(cmd.Context())
				_ = db.Close()
				if pErr != nil {
					return pErr
				}
				if items != nil {
					pending = items
				}
			}
			if asJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(pending)
			}
			if len(pending) == 0 {
				_, err := fmt.Fprintf(cmd.OutOrStdout(), "No pending durable approvals\n")
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "ID\tCONV\tTOOL\tMESSAGE")
			for _, p := range pending {
				_, _ = fmt.Fprintf(tw, "%s\tconv:%d\t%s\t%s\n", p.ID, p.ConversationID, p.ToolName, p.Message)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Output pending approvals as JSON")
	cmd.Flags().StringVar(&durableStore, "durable-store", "sqlite", "Durable storage kind (sqlite or jsonl)")
	cmd.Flags().StringVar(&durablePath, "durable-path", "", "Override durable storage file/dir path")
	return cmd
}

func newAgentResolveApprovalCmd(use string, allow bool) *cobra.Command {
	var durableStore, durablePath string
	action := "Approve"
	if !allow {
		action = "Deny"
	}
	cmd := &cobra.Command{
		Use:   use + " <approval-id>",
		Short: action + " a pending parked durable tool approval",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			appHome, _, err := resolveAgentAppHome(cmd)
			if err != nil {
				return err
			}
			sk, sp := resolveDurableStorage(appHome, durableStore, durablePath, false)
			if !durableStoreExists(sk, sp) {
				return fmt.Errorf("durable store %q does not exist", sp)
			}
			db := pidur.NewBackend(pidur.Config{
				StorageKind:    sk,
				StoragePath:    sp,
				AgentDir:       appHome.AgentDir,
				ApprovalPolicy: pidur.ApprovalRisky,
			})
			defer func() { _ = db.Close() }()

			res, err := db.ResolveApproval(cmd.Context(), args[0], allow)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s %s: %s\n", strings.ToLower(action), args[0], res)
			return err
		},
	}
	cmd.Flags().StringVar(&durableStore, "durable-store", "sqlite", "Durable storage kind (sqlite or jsonl)")
	cmd.Flags().StringVar(&durablePath, "durable-path", "", "Override durable storage file/dir path")
	return cmd
}

func preparePiPassthroughArgs(args []string, appHome piembed.AppHome, inheritPiHome bool) []string {
	if inheritPiHome {
		return append([]string(nil), args...)
	}
	for _, a := range args {
		if a == "--" {
			break
		}
		if a == "--agent-dir" || strings.HasPrefix(a, "--agent-dir=") {
			return append([]string(nil), args...)
		}
	}
	out := make([]string, 0, len(args)+2)
	out = append(out, "--agent-dir", appHome.AgentDir)
	out = append(out, args...)
	return out
}

// stripLeadingPipeGoFlags peels PipeGo root/agent persistent flags that Cobra
// leaves in args when a leaf command sets DisableFlagParsing=true (e.g.
// `pipego --home /dir agent --inherit-pi-home pi models --json`).
func stripLeadingPipeGoFlags(args []string) (homeFlag string, inherit bool, inheritSet bool, rest []string) {
	i := 0
	for i < len(args) {
		a := args[i]
		switch {
		case a == "--":
			rest = append(rest, args[i+1:]...)
			return homeFlag, inherit, inheritSet, rest
		case a == "--home" && i+1 < len(args):
			homeFlag = args[i+1]
			i += 2
		case strings.HasPrefix(a, "--home="):
			homeFlag = strings.TrimPrefix(a, "--home=")
			i++
		case a == "--no-global-config":
			i++
		case strings.HasPrefix(a, "--no-global-config="):
			i++
		case a == "--inherit-pi-home":
			inherit = true
			inheritSet = true
			i++
		case strings.HasPrefix(a, "--inherit-pi-home="):
			if b, err := strconv.ParseBool(strings.TrimPrefix(a, "--inherit-pi-home=")); err == nil {
				inherit = b
				inheritSet = true
			}
			i++
		default:
			rest = append(rest, args[i:]...)
			return homeFlag, inherit, inheritSet, rest
		}
	}
	return homeFlag, inherit, inheritSet, rest
}

func newAgentPiPassthroughCmd() *cobra.Command {
	return &cobra.Command{
		Use:                "pi [args...]",
		Short:              "Pass through any command directly to the embedded Pi CLI scoped to $PIPEGO_HOME/agent",
		DisableFlagParsing: true,
		RunE: func(_ *cobra.Command, args []string) error {
			homeFlag, inheritFlag, inheritSet, piArgs := stripLeadingPipeGoFlags(args)
			home, err := ResolveHome(homeFlag)
			if err != nil {
				return err
			}
			inherit := envBoolTrue("PIPEGO_HARNESS_INHERIT_PI_HOME")
			if inheritSet {
				inherit = inheritFlag
			}
			appHome, err := piembed.ResolveAppHome(agentAppHomeConfig(home, inherit))
			if err != nil {
				return err
			}
			if !inherit {
				prevPiHome, hadPiHome := os.LookupEnv("PI_HOME")
				prevPIGHome, hadPIGHome := os.LookupEnv("PIG_HOME")
				_ = os.Setenv("PI_HOME", appHome.RootDir)
				_ = os.Setenv("PIG_HOME", appHome.RootDir)
				defer func() {
					if hadPiHome {
						_ = os.Setenv("PI_HOME", prevPiHome)
					} else {
						_ = os.Unsetenv("PI_HOME")
					}
					if hadPIGHome {
						_ = os.Setenv("PIG_HOME", prevPIGHome)
					} else {
						_ = os.Unsetenv("PIG_HOME")
					}
				}()
			}
			finalArgs := preparePiPassthroughArgs(piArgs, appHome, inherit)
			runPiCLIMain(finalArgs, nil)
			return nil
		},
	}
}
