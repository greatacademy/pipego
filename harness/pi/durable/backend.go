package durable

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Pi-in-Go/PiG/ai"
	"github.com/Pi-in-Go/PiG/chord"
	picoding "github.com/Pi-in-Go/PiG/coding"
	pidurable "github.com/Pi-in-Go/PiG/durable"
	durableenv "github.com/Pi-in-Go/PiG/durable/env"
	envnode "github.com/Pi-in-Go/PiG/durable/env/node"
	durableharness "github.com/Pi-in-Go/PiG/durable/harness"
	durabletools "github.com/Pi-in-Go/PiG/durable/tools"

	"github.com/greatacademy/pipego/harness"
)

// Config configures an in-process Pi Durable Backend.
type Config struct {
	// StorageKind selects sqlite (default, pure-Go modernc.org/sqlite), jsonl, or memory.
	StorageKind StorageKind

	// StoragePath points to the SQLite file (e.g. $PIPEGO_HOME/agent/durable/state.db)
	// or the JSONL directory when StorageKind is sqlite or jsonl.
	StoragePath string

	// AgentDir points to the directory holding shared auth.json and models.json
	// (e.g. $PIPEGO_HOME/agent). Used to construct a shared Pi ModelRuntime when
	// Models is nil.
	AgentDir string

	// Models optionally supplies a caller-owned durable.Models implementation
	// (such as *ai.Models or *picoding.ModelRuntime). Takes precedence over AgentDir.
	Models pidurable.Models

	// DefaultModelSpec sets a fallback "provider/model" spec when SessionOptions
	// omits Provider/Model.
	DefaultModelSpec string

	// WorkDir sets the default working directory for durable execution environments.
	WorkDir string

	// DisableBuiltinCodingTools omits Pi Durable's built-in coding tools
	// (read, write, edit, bash/powershell) when true.
	DisableBuiltinCodingTools bool

	// Extensions installs additional Pi Durable extensions into the registry.
	Extensions []*pidurable.Extension

	// ExtraTools registers additional durable tools alongside built-in tools.
	ExtraTools []*pidurable.ToolRegistration

	// ApprovalPolicy enables crash-recoverable BeforeTool approval gating
	// (none, risky, or all).
	ApprovalPolicy ApprovalPolicy

	// ApprovalPredicate optionally overrides which tool calls require approval.
	ApprovalPredicate func(toolName string, args map[string]any) bool

	// ApprovalTimeout bounds how long a parked approval waits before expiring
	// (defaults to 24h).
	ApprovalTimeout time.Duration

	// ReadOnly opens the durable store in read-only inspection mode without
	// resuming scheduled tasks.
	ReadOnly bool

	// Now optionally supplies a custom epoch-millisecond clock (primarily for tests).
	Now func() float64

	// EventBuffer sizes per-session normalized Events() channels (default 256).
	EventBuffer int
}

// Backend implements harness.Backend over Pi's transactional durable harness.
// One Backend owns a single durable store (SQLite/JSONL/Memory) and shared model
// runtime; multiple concurrent sessions map to durable Conversations inside it.
type Backend struct {
	cfg Config

	mu          sync.Mutex
	closed      bool
	raw         durableharness.Harness
	storage     pidurable.Storage
	ownedModelR *picoding.ModelRuntime

	subMu       sync.RWMutex
	subscribers map[pidurable.ConversationId]map[*Session]struct{}
}

// NewBackend creates a lazily initialized Pi Durable Backend.
func NewBackend(cfg Config) *Backend {
	if cfg.EventBuffer <= 0 {
		cfg.EventBuffer = 256
	}
	return &Backend{
		cfg:         cfg,
		subscribers: make(map[pidurable.ConversationId]map[*Session]struct{}),
	}
}

func (b *Backend) ensureOpen(ctx context.Context) (durableharness.Harness, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil, errors.New("harness/pi/durable: backend closed")
	}
	if b.raw != nil {
		return b.raw, nil
	}

	policy, err := normalizeApprovalPolicy(b.cfg.ApprovalPolicy)
	if err != nil {
		return nil, err
	}
	kind, err := normalizeStorageKind(b.cfg.StorageKind)
	if err != nil {
		return nil, err
	}

	store, err := openStorage(ctx, kind, b.cfg.StoragePath, b.cfg.ReadOnly)
	if err != nil {
		return nil, err
	}

	models := b.cfg.Models
	var ownedRT *picoding.ModelRuntime
	if models == nil {
		agentDir := strings.TrimSpace(b.cfg.AgentDir)
		if agentDir == "" {
			agentDir = picoding.DefaultAgentDir()
		}
		authPath := filepath.Join(agentDir, "auth.json")
		modelsPath := filepath.Join(agentDir, "models.json")
		modelsPathPtr := &modelsPath
		rt, mErr := picoding.CreateModelRuntime(context.WithoutCancel(ctx), picoding.CreateModelRuntimeOptions{
			AuthPath:        authPath,
			ModelsPath:      &modelsPathPtr,
			ModelsStorePath: filepath.Join(agentDir, "models-store.json"),
		})
		if mErr != nil {
			_ = store.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("create durable model runtime: %w", mErr)
		}
		models = rt
		ownedRT = rt
	}

	registry := durableharness.CreateRegistry()
	if !b.cfg.DisableBuiltinCodingTools {
		if err := registry.Install(durabletools.CreateCodingTools(nil)); err != nil {
			if ownedRT != nil {
				ownedRT.Close()
			}
			_ = store.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("install durable coding tools: %w", err)
		}
	}
	if len(b.cfg.ExtraTools) > 0 {
		if err := registry.Install(&pidurable.Extension{
			Name:  "pipego.extra_tools",
			Tools: b.cfg.ExtraTools,
		}); err != nil {
			if ownedRT != nil {
				ownedRT.Close()
			}
			_ = store.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("install durable extra tools: %w", err)
		}
	}
	if policy != ApprovalNone || b.cfg.ApprovalPredicate != nil {
		if err := registry.Install(newApprovalExtension(policy, b.cfg.ApprovalPredicate, b.cfg.ApprovalTimeout, b.notifyPendingApproval)); err != nil {
			if ownedRT != nil {
				ownedRT.Close()
			}
			_ = store.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("install durable approval extension: %w", err)
		}
	}
	for _, ext := range b.cfg.Extensions {
		if ext == nil {
			continue
		}
		if err := registry.Install(ext); err != nil {
			if ownedRT != nil {
				ownedRT.Close()
			}
			_ = store.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("install durable extension %q: %w", ext.Name, err)
		}
	}

	defaultWorkDir := strings.TrimSpace(b.cfg.WorkDir)
	if defaultWorkDir == "" {
		defaultWorkDir, _ = os.Getwd()
	}

	hOpts := durableharness.HarnessOptions{
		Models:   models,
		Registry: registry,
		ReadOnly: b.cfg.ReadOnly,
		Now:      b.cfg.Now,
		Env: func(_ context.Context, target durableharness.EnvTarget) (durableenv.ExecutionEnv, error) {
			cwd := defaultWorkDir
			if target.Cwd != nil && strings.TrimSpace(*target.Cwd) != "" {
				cwd = *target.Cwd
			}
			return envnode.NewNodeExecutionEnv(envnode.NodeExecutionEnvOptions{Cwd: cwd}), nil
		},
		OnWake: func(durableharness.Wake) {},
	}

	opened, err := durableharness.OpenHarness(context.WithoutCancel(ctx), store, hOpts)
	if err != nil {
		if ownedRT != nil {
			ownedRT.Close()
		}
		_ = store.Close(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("open durable harness: %w", err)
	}
	if !b.cfg.ReadOnly {
		opened.Resume()
	}

	b.raw = opened
	b.storage = store
	b.ownedModelR = ownedRT
	return opened, nil
}

// RawHarness returns the underlying Pi durable Harness after initializing storage.
func (b *Backend) RawHarness(ctx context.Context) (durableharness.Harness, error) {
	return b.ensureOpen(ctx)
}

// Open opens or resumes a durable Conversation and returns a live harness.Session.
// Pass opts.ResumePath as "root", "<id>", or "conv:<id>" to reattach to an existing
// durable conversation (including across process restarts).
func (b *Backend) Open(ctx context.Context, opts harness.SessionOptions) (harness.Session, error) {
	h, err := b.ensureOpen(ctx)
	if err != nil {
		return nil, err
	}

	change := buildAgentChange(opts, b.cfg)

	var conv durableharness.Conversation
	resumeSpec := strings.TrimSpace(opts.ResumePath)
	switch {
	case strings.EqualFold(resumeSpec, "root"):
		conv, err = h.Root(ctx, &durableharness.RootOptions{Agent: change})
	case resumeSpec != "":
		id, pErr := parseConversationID(resumeSpec)
		if pErr != nil {
			return nil, pErr
		}
		conv, err = h.Conversation(ctx, id)
		if err != nil {
			return nil, err
		}
		if conv == nil {
			return nil, fmt.Errorf("harness/pi/durable: conversation %d not found", id)
		}
		if change != nil && !b.cfg.ReadOnly {
			if cErr := conv.Configure(ctx, *change); cErr != nil {
				return nil, fmt.Errorf("configure resumed durable conversation: %w", cErr)
			}
		}
	default:
		conv, err = h.CreateConversation(ctx, durableharness.ConversationCreateOptions{
			Agent: change,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("open durable conversation: %w", err)
	}

	return b.attachSession(ctx, h, conv)
}

func (b *Backend) attachSession(ctx context.Context, h durableharness.Harness, conv durableharness.Conversation) (*Session, error) {
	watch, err := conv.Watch(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, fmt.Errorf("watch durable conversation %d: %w", conv.Id(), err)
	}

	s := &Session{
		backend: b,
		raw:     h,
		conv:    conv,
		watch:   watch,
		events:  make(chan harness.Event, b.cfg.EventBuffer),
		closed:  make(chan struct{}),
		state:   newViewTracker(conv.Id()),
	}
	b.registerSubscriber(conv.Id(), s)

	// Seed baseline from the initial watch snapshot so reconnecting clients don't
	// replay historical text deltas, then surface any already-parked approvals.
	s.state.seed(watch.Value())
	watch.Start(func(_ context.Context, call chord.WatchCall[durableharness.ConversationView]) error {
		if call.Kind == chord.WatchCallValue {
			s.handleView(call.Value)
		}
		return nil
	})

	if pending, pErr := b.ListPendingApprovals(ctx); pErr == nil {
		for _, appr := range pending {
			if appr.ConversationID == int64(conv.Id()) {
				s.emitPendingApproval(appr)
			}
		}
	}

	return s, nil
}

// ListConversations returns all durable conversations in the store as harness.SessionSummary
// values. Pass this method directly to `harness.WithSessionLister(backend.ListConversations)`.
func (b *Backend) ListConversations(ctx context.Context) ([]harness.SessionSummary, error) {
	h, err := b.ensureOpen(ctx)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	store := b.storage
	b.mu.Unlock()
	if store == nil {
		return nil, nil
	}

	records, err := durableharness.ScanAll(func(cursor pidurable.Cursor) (pidurable.Page[pidurable.ConversationRecord, pidurable.Cursor], error) {
		return store.ScanConversations(ctx, pidurable.ConversationQuery{}, 256, cursor)
	})
	if err != nil {
		return nil, fmt.Errorf("scan durable conversations: %w", err)
	}

	summaries := make([]harness.SessionSummary, 0, len(records))
	for _, rec := range records {
		idStr := formatConversationRef(rec.Id)
		sum := harness.SessionSummary{
			ID:   idStr,
			Path: idStr,
			Name: "Durable Conversation " + strconv.FormatInt(int64(rec.Id), 10),
		}
		if ag, aErr := pidurable.Snapshot[durableharness.AgentState](ctx, h, durableharness.AgentDoc, rec.Id); aErr == nil && ag != nil && ag.Cwd != nil {
			sum.CWD = *ag.Cwd
		}
		if conv, cErr := h.Conversation(ctx, rec.Id); cErr == nil && conv != nil {
			if page, eErr := conv.Entries(ctx, pidurable.EntryQuery{}, 200, nil); eErr == nil {
				for _, entry := range page.Items {
					if entry.Kind == pidurable.UserEntry.Kind || entry.Kind == pidurable.AssistantEntry.Kind {
						sum.MessageCount++
					}
					for _, msg := range entry.Model {
						var tsMs int64
						switch m := msg.(type) {
						case ai.UserMessage:
							tsMs = m.Timestamp
						case ai.AssistantMessage:
							tsMs = m.Timestamp
						case ai.ToolResultMessage:
							tsMs = m.Timestamp
						}
						if tsMs > 0 {
							ts := time.UnixMilli(tsMs).UTC()
							if sum.CreatedAt.IsZero() || ts.Before(sum.CreatedAt) {
								sum.CreatedAt = ts
							}
							if ts.After(sum.UpdatedAt) {
								sum.UpdatedAt = ts
							}
						}
					}
				}
			}
		}
		summaries = append(summaries, sum)
	}
	slices.SortFunc(summaries, func(a, b harness.SessionSummary) int {
		if a.UpdatedAt.After(b.UpdatedAt) {
			return -1
		}
		if a.UpdatedAt.Before(b.UpdatedAt) {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return summaries, nil
}

// ListPendingApprovals inspects the durable store for all sleeping tool tasks
// waiting on a PipeGo approval signal (including tasks parked prior to a restart).
func (b *Backend) ListPendingApprovals(ctx context.Context) ([]PendingApproval, error) {
	h, err := b.ensureOpen(ctx)
	if err != nil {
		return nil, err
	}
	ins, err := h.Inspect(ctx)
	if err != nil {
		return nil, fmt.Errorf("inspect durable harness: %w", err)
	}
	return extractPendingApprovals(ins), nil
}

// ResolveApproval delivers a durable approval or denial signal to the sleeping
// task identified by approvalID, waking it from its checkpoint.
func (b *Backend) ResolveApproval(ctx context.Context, approvalID string, allow bool) (pidurable.SignalResult, error) {
	h, err := b.ensureOpen(ctx)
	if err != nil {
		return "", err
	}
	pending, err := b.ListPendingApprovals(ctx)
	if err != nil {
		return "", err
	}
	for _, item := range pending {
		if item.ID == approvalID {
			return durableharness.Signal(ctx, h, pidurable.TaskId(item.TaskID), approvalSignal, approvalID, approvalDecision{Allow: allow})
		}
	}
	return "", fmt.Errorf("harness/pi/durable: pending approval %q not found", approvalID)
}

// SendSignal delivers an arbitrary typed signal payload to a durable task.
func (b *Backend) SendSignal(ctx context.Context, taskID pidurable.TaskId, token pidurable.AnySignalSource, key string, value pidurable.JsonValue) (pidurable.SignalResult, error) {
	h, err := b.ensureOpen(ctx)
	if err != nil {
		return "", err
	}
	return h.SignalErased(ctx, taskID, token, key, value)
}

// Close closes the durable harness, settles owned credential writes (5s timeout),
// and releases storage.
func (b *Backend) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return b.CloseContext(ctx)
}

// CloseContext behaves like Close bounded by ctx.
func (b *Backend) CloseContext(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	raw := b.raw
	rt := b.ownedModelR
	b.raw = nil
	b.storage = nil
	b.ownedModelR = nil
	b.mu.Unlock()

	var errs []error
	if raw != nil {
		if err := raw.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if rt != nil {
		if err := rt.SettleCredentialWrites(ctx); err != nil {
			errs = append(errs, err)
		}
		rt.Close()
	}
	return errors.Join(errs...)
}

func (b *Backend) registerSubscriber(convID pidurable.ConversationId, s *Session) {
	b.subMu.Lock()
	defer b.subMu.Unlock()
	if b.subscribers[convID] == nil {
		b.subscribers[convID] = make(map[*Session]struct{})
	}
	b.subscribers[convID][s] = struct{}{}
}

func (b *Backend) unregisterSubscriber(convID pidurable.ConversationId, s *Session) {
	b.subMu.Lock()
	defer b.subMu.Unlock()
	if set := b.subscribers[convID]; set != nil {
		delete(set, s)
		if len(set) == 0 {
			delete(b.subscribers, convID)
		}
	}
}

func (b *Backend) notifyPendingApproval(appr PendingApproval) {
	b.subMu.RLock()
	set := b.subscribers[pidurable.ConversationId(appr.ConversationID)]
	targets := make([]*Session, 0, len(set))
	for s := range set {
		targets = append(targets, s)
	}
	b.subMu.RUnlock()

	for _, s := range targets {
		s.emitPendingApproval(appr)
	}
}

// Session implements harness.Session over one Pi Durable Conversation.
type Session struct {
	backend *Backend
	raw     durableharness.Harness
	conv    durableharness.Conversation
	watch   durableharness.ConversationWatch

	mu        sync.Mutex
	state     *viewTracker
	events    chan harness.Event
	closed    chan struct{}
	closeOnce sync.Once
}

// ConversationID returns the numeric durable ConversationId backing this session.
func (s *Session) ConversationID() pidurable.ConversationId { return s.conv.Id() }

// ListSessions lists all conversations in this session's backing durable store.
func (s *Session) ListSessions(ctx context.Context) ([]harness.SessionSummary, error) {
	return s.backend.ListConversations(ctx)
}

// Events returns the normalized stream of harness events for this conversation.
func (s *Session) Events() <-chan harness.Event { return s.events }

// Prompt durably submits user input (with optional images and steer/follow-up behavior).
func (s *Session) Prompt(ctx context.Context, text string, opts *harness.PromptOptions) error {
	select {
	case <-s.closed:
		return errors.New("durable pi session closed")
	default:
	}

	draft := pidurable.SubmissionDraft{
		Type:    pidurable.SubmissionTypeInput,
		Content: buildDurableUserInput(text, opts),
	}
	if opts != nil {
		switch opts.StreamingBehavior {
		case harness.StreamingSteer:
			draft.WhenBusy = pidurable.WhenBusySteer
		case harness.StreamingFollowUp:
			draft.WhenBusy = pidurable.WhenBusyFollowUp
		}
	}
	_, err := s.conv.Submit(ctx, draft)
	return err
}

// Steer submits mid-turn steering guidance into the durable conversation.
func (s *Session) Steer(ctx context.Context, text string, images []harness.ImageInput) error {
	return s.Prompt(ctx, text, &harness.PromptOptions{
		Images:            images,
		StreamingBehavior: harness.StreamingSteer,
	})
}

// FollowUp queues a durable follow-up message after the current run settles.
func (s *Session) FollowUp(ctx context.Context, text string, images []harness.ImageInput) error {
	return s.Prompt(ctx, text, &harness.PromptOptions{
		Images:            images,
		StreamingBehavior: harness.StreamingFollowUp,
	})
}

// Abort aborts active non-background tasks in this durable conversation.
func (s *Session) Abort(ctx context.Context) error {
	return s.conv.Abort(ctx, nil)
}

// RespondUI delivers a durable approval decision matching resp.ID.
func (s *Session) RespondUI(ctx context.Context, resp harness.UIResponse) error {
	allow := !resp.Cancelled && resp.Confirmed != nil && *resp.Confirmed
	_, err := s.backend.ResolveApproval(ctx, resp.ID, allow)
	return err
}

// State snapshots the durable conversation state.
func (s *Session) State(ctx context.Context) (harness.SessionState, error) {
	idStr := formatConversationRef(s.conv.Id())
	st := harness.SessionState{
		SessionID:   idStr,
		SessionFile: idStr,
		SessionName: "Durable Conversation " + strconv.FormatInt(int64(s.conv.Id()), 10),
	}
	if ag, err := s.conv.Agent(ctx); err == nil {
		if ag.Model != nil {
			st.Provider = ag.Model.Provider
			st.ModelID = ag.Model.ModelId
		}
		if ag.ThinkingLevel != "" {
			st.ThinkingLevel = string(ag.ThinkingLevel)
		}
	}
	if live, err := pidurable.Snapshot[durableharness.LiveState](ctx, s.raw, durableharness.LiveDoc, s.conv.Id()); err == nil && live != nil {
		st.IsStreaming = live.Run != nil
		st.IsCompacting = len(live.Compactions) > 0
	}
	if page, err := s.conv.Entries(ctx, pidurable.EntryQuery{}, 500, nil); err == nil {
		st.MessageCount = len(page.Items)
	}
	return st, nil
}

// Stats snapshots accumulated token and cost usage for this durable conversation.
func (s *Session) Stats(ctx context.Context) (harness.SessionStats, error) {
	out := harness.SessionStats{
		SessionID: formatConversationRef(s.conv.Id()),
	}
	if u, err := pidurable.Snapshot[durableharness.UsageState](ctx, s.raw, durableharness.UsageDoc, s.conv.Id()); err == nil && u != nil {
		addUsage := func(m map[string]ai.Usage) {
			for _, item := range m {
				out.InputTokens += int64(item.Input)
				out.OutputTokens += int64(item.Output)
				out.CacheReadTokens += int64(item.CacheRead)
				out.CacheWriteTokens += int64(item.CacheWrite)
				out.TotalTokens += int64(item.TotalTokens)
				out.Cost += item.Cost.Total
			}
		}
		addUsage(u.Models)
		addUsage(u.Tools)
	}
	if page, err := s.conv.Entries(ctx, pidurable.EntryQuery{}, 500, nil); err == nil {
		out.TotalMessages = len(page.Items)
		for _, e := range page.Items {
			switch e.Kind {
			case pidurable.UserEntry.Kind:
				out.UserMessages++
			case pidurable.AssistantEntry.Kind:
				out.AssistantMessages++
			case pidurable.ToolResultEntry.Kind:
				out.ToolResults++
			}
		}
	}
	return out, nil
}

// Compact triggers a durable manual compaction task and waits for it to settle.
func (s *Session) Compact(ctx context.Context, instructions string) (string, error) {
	var instrPtr *string
	if strings.TrimSpace(instructions) != "" {
		instrPtr = &instructions
	}
	taskID, err := s.conv.Compact(ctx, instrPtr)
	if err != nil {
		return "", err
	}
	settled, err := s.raw.WaitForTask(ctx, taskID)
	if err != nil {
		return "", err
	}
	if settled.State.Outcome != nil && settled.State.Outcome.Error != nil {
		return "", errors.New(settled.State.Outcome.Error.Message)
	}
	return "compacted", nil
}

// SetModel updates the durable conversation's configured provider/model.
func (s *Session) SetModel(ctx context.Context, provider, modelID string) error {
	return s.conv.Configure(ctx, durableharness.AgentChange{
		Model: durableharness.SetTo(pidurable.ModelRef{
			Provider: strings.TrimSpace(provider),
			ModelId:  strings.TrimSpace(modelID),
		}),
	})
}

// SetThinkingLevel updates the durable conversation's reasoning thinking level.
func (s *Session) SetThinkingLevel(ctx context.Context, level string) error {
	return s.conv.Configure(ctx, durableharness.AgentChange{
		ThinkingLevel: durableharness.SetTo(ai.ModelThinkingLevel(strings.TrimSpace(level))),
	})
}

// Fork creates a new durable forked conversation at the specified entry ID
// (or latest entry when entryID is empty) and switches this session handle to it.
func (s *Session) Fork(ctx context.Context, entryID string) (string, error) {
	var at pidurable.EntryId
	if strings.TrimSpace(entryID) != "" {
		parsed, err := strconv.ParseInt(strings.TrimSpace(entryID), 10, 64)
		if err != nil {
			return "", fmt.Errorf("invalid durable entry ID %q: %w", entryID, err)
		}
		at = pidurable.EntryId(parsed)
	} else {
		page, err := s.conv.Entries(ctx, pidurable.EntryQuery{}, 1, nil)
		if err != nil {
			return "", err
		}
		if len(page.Items) == 0 {
			return "", errors.New("cannot fork empty durable conversation")
		}
		at = page.Items[0].Id
	}
	forked, err := s.conv.Fork(ctx, at, durableharness.ConversationCreateOptions{})
	if err != nil {
		return "", err
	}
	if err := s.rebindConversation(ctx, forked); err != nil {
		return "", err
	}
	return formatConversationRef(forked.Id()), nil
}

// SwitchSession switches this session handle to another durable conversation
// identified by "root", "<id>", or "conv:<id>".
func (s *Session) SwitchSession(ctx context.Context, sessionPath string) error {
	var target durableharness.Conversation
	var err error
	if strings.EqualFold(strings.TrimSpace(sessionPath), "root") {
		target, err = s.raw.Root(ctx, nil)
	} else {
		id, pErr := parseConversationID(sessionPath)
		if pErr != nil {
			return pErr
		}
		target, err = s.raw.Conversation(ctx, id)
		if err == nil && target == nil {
			return fmt.Errorf("harness/pi/durable: conversation %d not found", id)
		}
	}
	if err != nil {
		return err
	}
	return s.rebindConversation(ctx, target)
}

func (s *Session) rebindConversation(ctx context.Context, next durableharness.Conversation) error {
	newWatch, err := next.Watch(context.WithoutCancel(ctx), nil)
	if err != nil {
		return err
	}

	s.mu.Lock()
	oldID := s.conv.Id()
	oldWatch := s.watch
	s.conv = next
	s.watch = newWatch
	s.state = newViewTracker(next.Id())
	s.state.seed(newWatch.Value())
	s.mu.Unlock()

	s.backend.unregisterSubscriber(oldID, s)
	if oldWatch != nil {
		_, _ = oldWatch.Stop()
	}
	s.backend.registerSubscriber(next.Id(), s)

	newWatch.Start(func(_ context.Context, call chord.WatchCall[durableharness.ConversationView]) error {
		if call.Kind == chord.WatchCallValue {
			s.handleView(call.Value)
		}
		return nil
	})
	return nil
}

// Close detaches this session's watch without closing the shared durable Backend
// or aborting durable background/parked tasks.
func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		convID := s.conv.Id()
		w := s.watch
		s.mu.Unlock()

		s.backend.unregisterSubscriber(convID, s)
		if w != nil {
			_, _ = w.Stop()
		}
		close(s.closed)
		close(s.events)
	})
	return nil
}

func (s *Session) emitEvent(ev harness.Event) {
	select {
	case <-s.closed:
		return
	default:
	}
	select {
	case s.events <- ev:
	case <-s.closed:
	default:
	}
}

func (s *Session) emitPendingApproval(appr PendingApproval) {
	s.emitEvent(harness.Event{
		Type:      harness.EventUIRequest,
		SessionID: formatConversationRef(pidurable.ConversationId(appr.ConversationID)),
		UIRequest: &harness.UIRequest{
			ID:      appr.ID,
			Method:  "confirm",
			Title:   appr.Title,
			Message: appr.Message,
		},
	})
}

func (s *Session) handleView(view durableharness.ConversationView) {
	s.mu.Lock()
	events := s.state.advance(view)
	s.mu.Unlock()

	for _, ev := range events {
		s.emitEvent(ev)
	}
}

type toolTrack struct {
	started bool
	done    bool
	lastOut string
}

type viewTracker struct {
	convID         pidurable.ConversationId
	sessionID      string
	runActive      bool
	runTaskID      pidurable.TaskId
	genAttempt     int
	textStarted    bool
	lastText       string
	thinkStarted   bool
	lastThinking   string
	lastEntryID    pidurable.EntryId
	lastFailureKey string
	compacting     bool
	tools          map[string]*toolTrack
}

func newViewTracker(convID pidurable.ConversationId) *viewTracker {
	return &viewTracker{
		convID:    convID,
		sessionID: formatConversationRef(convID),
		tools:     make(map[string]*toolTrack),
	}
}

func decodeLiveState(view durableharness.ConversationView) durableharness.LiveState {
	rawObj, ok := view.Docs.Get(durableharness.LiveDoc.AnyDefinition().Kind)
	if !ok || rawObj == nil {
		return durableharness.LiveState{}
	}
	raw, err := json.Marshal(rawObj)
	if err != nil {
		return durableharness.LiveState{}
	}
	var ls durableharness.LiveState
	_ = json.Unmarshal(raw, &ls)
	return ls
}

func (vt *viewTracker) seed(view durableharness.ConversationView) {
	for _, e := range view.Entries {
		if e.Id > vt.lastEntryID {
			vt.lastEntryID = e.Id
		}
	}
	ls := decodeLiveState(view)
	if ls.Run != nil {
		vt.runActive = true
		vt.runTaskID = ls.Run.TaskId
	}
	if ls.RunFailure != nil {
		vt.lastFailureKey = fmt.Sprintf("%d:%s", ls.RunFailure.TaskId, ls.RunFailure.Reason)
	}
	vt.compacting = len(ls.Compactions) > 0
}

func (vt *viewTracker) advance(view durableharness.ConversationView) []harness.Event {
	var out []harness.Event
	ls := decodeLiveState(view)

	// 1. Detect run start.
	if ls.Run != nil && (!vt.runActive || vt.runTaskID != ls.Run.TaskId) {
		vt.runActive = true
		vt.runTaskID = ls.Run.TaskId
		vt.resetGeneration()
		vt.tools = make(map[string]*toolTrack)
		out = append(out, harness.Event{Type: harness.EventAgentStart, SessionID: vt.sessionID})
	}

	// 2. Track compaction transitions.
	nowCompacting := len(ls.Compactions) > 0
	if nowCompacting && !vt.compacting {
		vt.compacting = true
		out = append(out, harness.Event{Type: harness.EventCompactionStart, SessionID: vt.sessionID})
	} else if !nowCompacting && vt.compacting {
		vt.compacting = false
		out = append(out, harness.Event{Type: harness.EventCompactionEnd, SessionID: vt.sessionID})
	}

	// 3. Stream live generation partials.
	if ls.Generation != nil && ls.Generation.Message != nil {
		if ls.Generation.Attempt != vt.genAttempt {
			vt.resetGeneration()
			vt.genAttempt = ls.Generation.Attempt
		}
		text, thinking := extractAssistantContent(ls.Generation.Message)
		out = append(out, vt.diffTextAndThinking(text, thinking)...)
	}

	// 4. Inspect newly committed transcript entries (captures final assistant text
	//    even for fast non-throttled completions and tool results).
	for _, entry := range view.Entries {
		if entry.Id <= vt.lastEntryID {
			continue
		}
		vt.lastEntryID = entry.Id
		if entry.Kind == pidurable.AssistantEntry.Kind {
			for _, msg := range entry.Model {
				if am, ok := msg.(ai.AssistantMessage); ok {
					text, thinking := extractAssistantContent(&am)
					out = append(out, vt.diffTextAndThinking(text, thinking)...)
					if vt.thinkStarted {
						out = append(out, harness.Event{Type: harness.EventThinkingEnd, SessionID: vt.sessionID, Thinking: vt.lastThinking})
					}
					if vt.textStarted {
						out = append(out, harness.Event{Type: harness.EventTextEnd, SessionID: vt.sessionID, Text: vt.lastText})
					}
					vt.resetGeneration()
				}
			}
		}
	}

	// 5. Track tool execution slots.
	for _, slot := range ls.Tools {
		tr := vt.tools[slot.CallId]
		if tr == nil {
			tr = &toolTrack{}
			vt.tools[slot.CallId] = tr
		}
		if !tr.started && (slot.Status == durableharness.ToolSlotRunning || slot.Status == durableharness.ToolSlotSleeping || slot.Status == durableharness.ToolSlotDone) {
			tr.started = true
			out = append(out, harness.Event{
				Type:       harness.EventToolStart,
				SessionID:  vt.sessionID,
				ToolCallID: slot.CallId,
				ToolName:   slot.Name,
			})
		}
		if slot.Output != nil && *slot.Output != tr.lastOut {
			delta := strings.TrimPrefix(*slot.Output, tr.lastOut)
			tr.lastOut = *slot.Output
			if delta != "" {
				out = append(out, harness.Event{
					Type:       harness.EventToolUpdate,
					SessionID:  vt.sessionID,
					ToolCallID: slot.CallId,
					ToolName:   slot.Name,
					ToolResult: delta,
				})
			}
		}
		if !tr.done && slot.Status == durableharness.ToolSlotDone {
			tr.done = true
			resText := tr.lastOut
			isErr := false
			for _, d := range slot.Diagnostics {
				if d.Severity == pidurable.SeverityError {
					isErr = true
					if resText == "" {
						resText = d.Message
					}
				}
			}
			out = append(out, harness.Event{
				Type:        harness.EventToolEnd,
				SessionID:   vt.sessionID,
				ToolCallID:  slot.CallId,
				ToolName:    slot.Name,
				ToolResult:  resText,
				ToolIsError: isErr,
			})
		}
	}

	// 6. Report new run failures.
	if ls.RunFailure != nil {
		fk := fmt.Sprintf("%d:%s", ls.RunFailure.TaskId, ls.RunFailure.Reason)
		if fk != vt.lastFailureKey {
			vt.lastFailureKey = fk
			msg := string(ls.RunFailure.Reason)
			if ls.RunFailure.Detail != nil && *ls.RunFailure.Detail != "" {
				msg = *ls.RunFailure.Detail
			}
			out = append(out, harness.Event{
				Type:      harness.EventError,
				SessionID: vt.sessionID,
				Error:     msg,
			})
		}
	}

	// 7. Detect run settle.
	if ls.Run == nil && vt.runActive {
		aborted := ls.RunFailure != nil && ls.RunFailure.Reason == durableharness.RunAborted
		vt.runActive = false
		vt.runTaskID = 0
		vt.resetGeneration()
		vt.tools = make(map[string]*toolTrack)
		out = append(out,
			harness.Event{Type: harness.EventAgentEnd, SessionID: vt.sessionID},
			harness.Event{Type: harness.EventAgentSettled, SessionID: vt.sessionID, Aborted: aborted},
		)
	}

	return out
}

func (vt *viewTracker) resetGeneration() {
	vt.genAttempt = 0
	vt.textStarted = false
	vt.lastText = ""
	vt.thinkStarted = false
	vt.lastThinking = ""
}

func (vt *viewTracker) diffTextAndThinking(text, thinking string) []harness.Event {
	var out []harness.Event
	if thinking != "" && thinking != vt.lastThinking {
		if !vt.thinkStarted {
			vt.thinkStarted = true
			out = append(out, harness.Event{Type: harness.EventThinkingStart, SessionID: vt.sessionID})
		}
		delta := thinking
		if strings.HasPrefix(thinking, vt.lastThinking) {
			delta = thinking[len(vt.lastThinking):]
		}
		vt.lastThinking = thinking
		if delta != "" {
			out = append(out, harness.Event{Type: harness.EventThinkingDelta, SessionID: vt.sessionID, Thinking: delta})
		}
	}
	if text != "" && text != vt.lastText {
		if !vt.textStarted {
			vt.textStarted = true
			out = append(out, harness.Event{Type: harness.EventTextStart, SessionID: vt.sessionID})
		}
		delta := text
		if strings.HasPrefix(text, vt.lastText) {
			delta = text[len(vt.lastText):]
		}
		vt.lastText = text
		if delta != "" {
			out = append(out, harness.Event{Type: harness.EventTextDelta, SessionID: vt.sessionID, Text: delta})
		}
	}
	return out
}

func extractAssistantContent(am *ai.AssistantMessage) (text, thinking string) {
	if am == nil {
		return "", ""
	}
	var tb, thb strings.Builder
	for _, block := range am.Content {
		switch b := block.(type) {
		case ai.TextContent:
			tb.WriteString(b.Text)
		case ai.ThinkingContent:
			thb.WriteString(b.Thinking)
		}
	}
	return tb.String(), thb.String()
}

func buildAgentChange(opts harness.SessionOptions, cfg Config) *durableharness.AgentChange {
	var ch durableharness.AgentChange
	var changed bool

	provider := strings.TrimSpace(opts.Provider)
	model := strings.TrimSpace(opts.Model)
	if provider == "" && model == "" && strings.TrimSpace(cfg.DefaultModelSpec) != "" {
		if p, m, ok := strings.Cut(strings.TrimSpace(cfg.DefaultModelSpec), "/"); ok {
			provider, model = strings.TrimSpace(p), strings.TrimSpace(m)
		}
	}
	if provider != "" && model != "" {
		ch.Model = durableharness.SetTo(pidurable.ModelRef{Provider: provider, ModelId: model})
		changed = true
	}
	if strings.TrimSpace(opts.ThinkingLevel) != "" {
		ch.ThinkingLevel = durableharness.SetTo(ai.ModelThinkingLevel(strings.TrimSpace(opts.ThinkingLevel)))
		changed = true
	}
	if strings.TrimSpace(opts.SystemPrompt) != "" {
		ch.Instructions = durableharness.SetTo(strings.TrimSpace(opts.SystemPrompt))
		changed = true
	}
	cwd := strings.TrimSpace(opts.WorkDir)
	if cwd == "" {
		cwd = strings.TrimSpace(cfg.WorkDir)
	}
	if cwd != "" {
		ch.Cwd = durableharness.SetTo(cwd)
		changed = true
	}
	if !changed {
		return nil
	}
	return &ch
}

func buildDurableUserInput(text string, opts *harness.PromptOptions) pidurable.UserInput {
	if opts == nil || len(opts.Images) == 0 {
		return ai.UserText(text)
	}
	blocks := make([]ai.UserContentBlock, 0, len(opts.Images)+1)
	if text != "" {
		blocks = append(blocks, ai.TextContent{Text: text})
	}
	for _, img := range opts.Images {
		mime := img.MIMEType
		if mime == "" {
			mime = "image/jpeg"
		}
		blocks = append(blocks, ai.ImageContent{
			Data:     base64.StdEncoding.EncodeToString(img.Data),
			MimeType: mime,
		})
	}
	return ai.UserContentBlocks(blocks)
}

func formatConversationRef(id pidurable.ConversationId) string {
	return "conv:" + strconv.FormatInt(int64(id), 10)
}

func parseConversationID(raw string) (pidurable.ConversationId, error) {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimPrefix(trimmed, "conv:")
	id, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("harness/pi/durable: invalid conversation id %q: %w", raw, err)
	}
	return pidurable.ConversationId(id), nil
}
