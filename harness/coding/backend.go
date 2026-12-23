package coding

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Pi-in-Go/PiG/agent"
	"github.com/Pi-in-Go/PiG/ai"
	pigcoding "github.com/Pi-in-Go/PiG/coding"
	"github.com/Pi-in-Go/PiG/coding/extension"

	"github.com/greatacademy/pipego/harness"
)

// Config configures the in-process PiG coding-agent harness Backend.
type Config struct {
	// Home configures isolated application directories (AgentDir, SessionDir,
	// CacheDir) used whenever SessionOptions.Home.RootDir is empty.
	// By default (InheritPiGHome == false), monolithic apps never touch `~/.pig`.
	Home harness.AppHomeConfig

	// Model optionally provides a pre-built *ai.Model (useful for custom
	// providers or local OpenAI-compatible endpoints). When nil, Open resolves
	// `Provider/Model` via PiG's BuildModel against AgentDir's models.json/auth.json.
	Model *ai.Model

	// DefaultModelSpec optionally sets a default `"provider/model"` spec when
	// neither Config.Model nor SessionOptions.Model is supplied.
	DefaultModelSpec string

	// InMemorySettings keeps PiG settings purely in memory (no settings.json I/O).
	InMemorySettings bool

	// ProjectTrusted controls whether project-local `.pig/settings.json` under
	// WorkDir is loaded. Nil preserves PiG's SDK default.
	ProjectTrusted *bool

	// Extensions pre-loads in-process Go extensions into the Runtime.
	Extensions []extension.Extension

	// ExtraTools adds caller-owned tools on top of built-in and extension tools.
	ExtraTools []agent.AgentTool

	// BeforeToolCall hooks run before each tool call and may block or audit it.
	BeforeToolCall []agent.BeforeToolCallHook

	// AllowedTools / ExcludedTools / NoTools / SkipBuiltinTools mirror PiG's
	// SessionStartOptions tool controls.
	AllowedTools     map[string]struct{}
	ExcludedTools    map[string]struct{}
	NoTools          string
	SkipBuiltinTools bool

	// EventBuffer sizes the normalized Events() channel (default 256).
	EventBuffer int
}

// Backend implements harness.Backend by embedding PiG's coding Runtime
// directly inside the Go process.
type Backend struct {
	cfg Config
}

// NewBackend creates a new in-process PiG coding Backend.
func NewBackend(cfg Config) *Backend {
	if cfg.EventBuffer <= 0 {
		cfg.EventBuffer = 256
	}
	return &Backend{cfg: cfg}
}

// Open resolves the isolated AppHome, creates PiG Services + Runtime + Session,
// binds the interactive UIContext bridge, and subscribes to PiG's event stream.
func (b *Backend) Open(ctx context.Context, opts harness.SessionOptions) (harness.Session, error) {
	home := opts.Home
	if home.RootDir == "" {
		resolved, err := harness.ResolveAppHome(b.cfg.Home)
		if err != nil {
			return nil, fmt.Errorf("resolve app home: %w", err)
		}
		home = resolved
	}
	if !opts.NoSession || !b.cfg.InMemorySettings {
		if err := home.EnsureDirs(); err != nil {
			return nil, err
		}
	}

	workDir := opts.WorkDir
	if workDir == "" {
		var err error
		workDir, err = os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working directory: %w", err)
		}
	}

	svcOpts := pigcoding.CreateAgentSessionServicesOptions{
		CWD:            workDir,
		AgentDir:       home.AgentDir,
		ProjectTrusted: b.cfg.ProjectTrusted,
	}
	if b.cfg.InMemorySettings {
		svcOpts.SettingsManager = pigcoding.NewInMemorySettingsManager(pigcoding.Settings{})
	}

	var memMgr *pigcoding.SessionManager
	if opts.NoSession {
		var err error
		memMgr, err = pigcoding.NewInMemorySessionManager(workDir)
		if err != nil {
			return nil, fmt.Errorf("create in-memory session manager: %w", err)
		}
		svcOpts.SessionManager = memMgr
	}

	svcs, err := pigcoding.CreateAgentSessionServices(svcOpts)
	if err != nil {
		return nil, fmt.Errorf("create pig services: %w", err)
	}

	rt, err := pigcoding.NewRuntime(pigcoding.RuntimeOptions{
		Services:      svcs,
		NewExtensions: b.cfg.Extensions,
		AbortContext:  ctx,
	})
	if err != nil {
		svcs.Close()
		return nil, fmt.Errorf("create pig runtime: %w", err)
	}

	model := b.cfg.Model
	if model == nil {
		spec := modelSpec(opts.Provider, opts.Model, b.cfg.DefaultModelSpec)
		if spec == "" {
			_ = rt.Close()
			svcs.Close()
			return nil, errors.New("harness/coding: Model or Provider/Model spec is required")
		}
		model, err = pigcoding.BuildModel(spec, svcs)
		if err != nil {
			_ = rt.Close()
			svcs.Close()
			return nil, fmt.Errorf("build pig model %q: %w", spec, err)
		}
	}

	startOpts := pigcoding.SessionStartOptions{
		SessionManager:   memMgr,
		Model:            model,
		ThinkingLevel:    ai.ModelThinkingLevel(opts.ThinkingLevel),
		SystemPrompt:     opts.SystemPrompt,
		AllowedTools:     b.cfg.AllowedTools,
		ExcludedTools:    b.cfg.ExcludedTools,
		NoTools:          b.cfg.NoTools,
		SkipBuiltinTools: b.cfg.SkipBuiltinTools,
		BeforeToolCall:   b.cfg.BeforeToolCall,
		ExtraTools:       b.cfg.ExtraTools,
		ResumePath:       opts.ResumePath,
		SessionDir:       home.SessionDir,
		NoSession:        opts.NoSession,
	}

	pigSess, err := rt.New(startOpts)
	if err != nil {
		_ = rt.Close()
		svcs.Close()
		return nil, fmt.Errorf("create pig session: %w", err)
	}
	if opts.SessionName != "" {
		_ = pigSess.SetSessionName(opts.SessionName)
	}

	s := &Session{
		home:   home,
		svcs:   svcs,
		rt:     rt,
		sess:   pigSess,
		events: make(chan harness.Event, b.cfg.EventBuffer),
		closed: make(chan struct{}),
	}
	s.ui = newUIBridge(s.emitEvent)
	if err := pigSess.BindExtensions(ctx, pigcoding.ExtensionBindings{
		UIContext: s.ui,
		Mode:      extension.ModeRPC,
	}); err != nil {
		_ = pigSess.Close()
		_ = rt.Close()
		svcs.Close()
		return nil, fmt.Errorf("bind pig extensions: %w", err)
	}

	s.unsubscribe = pigSess.Subscribe(s.onPiGEvent)
	return s, nil
}

// Session implements harness.Session over an in-process PiG coding.Session.
type Session struct {
	home        harness.AppHome
	svcs        *pigcoding.AgentSessionServices
	rt          *pigcoding.Runtime
	sess        *pigcoding.Session
	ui          *uiBridge
	unsubscribe func()

	events    chan harness.Event
	closed    chan struct{}
	closeOnce sync.Once

	promptMu sync.Mutex
	promptWg sync.WaitGroup
}

// Home returns the resolved isolated AppHome backing this session.
func (s *Session) Home() harness.AppHome { return s.home }

// PiGSession exposes the underlying in-process *pigcoding.Session for advanced
// host integration (e.g. direct tree inspection or HTML export).
func (s *Session) PiGSession() *pigcoding.Session { return s.sess }

// UIContext exposes the interactive UIContext bridge bound to PiG extensions.
func (s *Session) UIContext() extension.UIContext { return s.ui }

// Events returns the normalized harness event stream.
func (s *Session) Events() <-chan harness.Event { return s.events }

// Prompt dispatches a user prompt asynchronously onto the embedded PiG session.
// Streaming deltas and completion arrive on Events() ending with EventAgentSettled.
func (s *Session) Prompt(ctx context.Context, text string, opts *harness.PromptOptions) error {
	select {
	case <-s.closed:
		return errors.New("coding session closed")
	default:
	}

	var pigOpts *pigcoding.PromptOptions
	if opts != nil {
		pigOpts = &pigcoding.PromptOptions{
			Images: encodePiGImages(opts.Images),
		}
		switch opts.StreamingBehavior {
		case harness.StreamingSteer:
			pigOpts.StreamingBehavior = extension.DeliverAsSteer
		case harness.StreamingFollowUp:
			pigOpts.StreamingBehavior = extension.DeliverAsFollowUp
		}
	}

	if s.sess.IsStreaming() && (pigOpts == nil || pigOpts.StreamingBehavior == "") {
		return errors.New("coding session is already streaming; specify StreamingSteer or StreamingFollowUp")
	}

	// PiG's Session.Prompt blocks until AgentSettledEvent when starting a run,
	// whereas Steer/FollowUp return once queued. Run Prompt in a tracked
	// goroutine so harness.Session.Prompt stays uniformly non-blocking.
	promptCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	go func() {
		select {
		case <-s.closed:
			cancel()
		case <-promptCtx.Done():
		}
	}()

	s.promptMu.Lock()
	select {
	case <-s.closed:
		s.promptMu.Unlock()
		cancel()
		return errors.New("coding session closed")
	default:
		s.promptWg.Add(1)
	}
	s.promptMu.Unlock()

	go func() {
		defer s.promptWg.Done()
		defer cancel()
		var err error
		if pigOpts != nil {
			err = s.sess.Prompt(promptCtx, text, pigOpts)
		} else {
			err = s.sess.Prompt(promptCtx, text)
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			s.emitEvent(harness.Event{Type: harness.EventError, SessionID: s.sess.ID(), Error: err.Error()})
		}
	}()
	return nil
}

// Steer queues a mid-turn steering message into the active PiG run.
func (s *Session) Steer(ctx context.Context, text string, images []harness.ImageInput) error {
	_, err := s.sess.Steer(ctx, text, encodePiGImages(images), nil)
	return err
}

// FollowUp queues a message to run once the active PiG turn settles.
func (s *Session) FollowUp(ctx context.Context, text string, images []harness.ImageInput) error {
	_, err := s.sess.FollowUp(ctx, text, encodePiGImages(images), nil)
	return err
}

// Abort cancels the currently active PiG turn.
func (s *Session) Abort(ctx context.Context) error {
	return s.sess.Abort(ctx)
}

// RespondUI resolves a pending interactive UIRequest (Confirm/Select/Input).
func (s *Session) RespondUI(_ context.Context, resp harness.UIResponse) error {
	return s.ui.Respond(resp)
}

// State snapshots the live PiG session state.
func (s *Session) State(_ context.Context) (harness.SessionState, error) {
	st := harness.SessionState{
		SessionID:           s.sess.ID(),
		SessionFile:         s.sess.Path(),
		SessionName:         s.sess.SessionName(),
		ThinkingLevel:       string(s.sess.ThinkingLevel()),
		IsStreaming:         s.sess.IsStreaming(),
		IsCompacting:        s.sess.IsCompacting(),
		AutoCompaction:      s.sess.AutoCompactionEnabled(),
		SteeringMode:        string(s.sess.SteeringMode()),
		FollowUpMode:        string(s.sess.FollowUpMode()),
		PendingMessageCount: s.sess.PendingMessageCount(),
	}
	if m := s.sess.Model(); m != nil {
		if m.Provider != nil {
			st.Provider = m.Provider.ID()
		}
		st.ModelID = m.ID
	}
	stats := s.sess.GetSessionStats()
	st.MessageCount = stats.TotalMessages
	return st, nil
}

// Stats returns accumulated token, cost, and context usage metrics.
func (s *Session) Stats(_ context.Context) (harness.SessionStats, error) {
	st := s.sess.GetSessionStats()
	out := harness.SessionStats{
		SessionID:         st.SessionID,
		UserMessages:      st.UserMessages,
		AssistantMessages: st.AssistantMessages,
		ToolCalls:         st.ToolCalls,
		ToolResults:       st.ToolResults,
		TotalMessages:     st.TotalMessages,
		InputTokens:       int64(st.Tokens.Input),
		OutputTokens:      int64(st.Tokens.Output),
		CacheReadTokens:   int64(st.Tokens.CacheRead),
		CacheWriteTokens:  int64(st.Tokens.CacheWrite),
		TotalTokens:       int64(st.Tokens.Total),
		Cost:              st.Cost,
	}
	if st.ContextUsage != nil {
		out.ContextWindow = st.ContextUsage.ContextWindow
		if st.ContextUsage.Percent != nil {
			out.ContextPercent = *st.ContextUsage.Percent
		}
	}
	return out, nil
}

// Compact runs PiG context compaction and returns the summary.
func (s *Session) Compact(ctx context.Context, instructions string) (string, error) {
	res, err := s.sess.Compact(ctx, instructions)
	if err != nil {
		return "", err
	}
	if res == nil {
		return "", nil
	}
	return res.Summary, nil
}

// SetModel resolves `"provider/modelID"` through PiG's registry and activates it.
func (s *Session) SetModel(_ context.Context, provider, modelID string) error {
	spec := modelSpec(provider, modelID, "")
	m, err := pigcoding.BuildModel(spec, s.svcs)
	if err != nil {
		return fmt.Errorf("build model %q: %w", spec, err)
	}
	return s.sess.SetModel(m)
}

// SetThinkingLevel updates the session reasoning effort level.
func (s *Session) SetThinkingLevel(_ context.Context, level string) error {
	return s.sess.SetThinkingLevel(ai.ModelThinkingLevel(level))
}

// Fork branches the session before entryID and returns the forked user text.
func (s *Session) Fork(_ context.Context, entryID string) (string, error) {
	return s.sess.ForkToNewSessionWithText(entryID)
}

// SwitchSession loads another persisted JSONL session file.
func (s *Session) SwitchSession(_ context.Context, sessionPath string) error {
	return s.sess.SwitchSession(sessionPath)
}

// Close aborts any active run, unsubscribes, and releases PiG Session, Runtime,
// and Services resources cleanly.
func (s *Session) Close() error {
	var firstErr error
	s.closeOnce.Do(func() {
		s.promptMu.Lock()
		close(s.closed)
		s.promptMu.Unlock()

		s.ui.CancelAll()
		_ = s.sess.Abort(context.Background())
		s.promptWg.Wait()

		if s.unsubscribe != nil {
			s.unsubscribe()
		}
		if err := s.sess.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := s.rt.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.svcs.Close()
		close(s.events)
	})
	return firstErr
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

func (s *Session) onPiGEvent(raw agent.AgentEvent) {
	sid := s.sess.ID()
	switch ev := raw.(type) {
	case agent.AgentStartEvent:
		s.emitEvent(harness.Event{Type: harness.EventAgentStart, SessionID: sid})
	case agent.AgentEndEvent:
		s.emitEvent(harness.Event{Type: harness.EventAgentEnd, SessionID: sid, WillRetry: ev.WillRetry})
	case agent.AgentSettledEvent:
		s.emitEvent(harness.Event{Type: harness.EventAgentSettled, SessionID: sid, Aborted: ev.Aborted})
	case agent.TurnStartEvent:
		s.emitEvent(harness.Event{Type: harness.EventTurnStart, SessionID: sid})
	case agent.TurnEndEvent:
		s.emitEvent(harness.Event{Type: harness.EventTurnEnd, SessionID: sid})
	case agent.MessageUpdateEvent:
		switch ae := ev.AssistantMessageEvent.(type) {
		case ai.TextStartEvent:
			s.emitEvent(harness.Event{Type: harness.EventTextStart, SessionID: sid})
		case ai.TextDeltaEvent:
			s.emitEvent(harness.Event{Type: harness.EventTextDelta, SessionID: sid, Text: ae.Delta})
		case ai.TextEndEvent:
			s.emitEvent(harness.Event{Type: harness.EventTextEnd, SessionID: sid, Text: ae.Content})
		case ai.ThinkingStartEvent:
			s.emitEvent(harness.Event{Type: harness.EventThinkingStart, SessionID: sid})
		case ai.ThinkingDeltaEvent:
			s.emitEvent(harness.Event{Type: harness.EventThinkingDelta, SessionID: sid, Thinking: ae.Delta})
		case ai.ThinkingEndEvent:
			s.emitEvent(harness.Event{Type: harness.EventThinkingEnd, SessionID: sid, Thinking: ae.Content})
		case ai.ErrorEvent:
			msg := "assistant stream error"
			if ae.Error != nil && ae.Error.ErrorMessage != "" {
				msg = ae.Error.ErrorMessage
			}
			s.emitEvent(harness.Event{Type: harness.EventError, SessionID: sid, Error: msg})
		}
	case agent.MessageEndEvent:
		if ev.Message.Assistant != nil && ev.Message.Assistant.StopReason == ai.StopReasonError {
			msg := ev.Message.Assistant.ErrorMessage
			if msg == "" {
				msg = "assistant turn failed"
			}
			s.emitEvent(harness.Event{Type: harness.EventError, SessionID: sid, Error: msg})
		}
	case agent.ToolExecutionStartEvent:
		s.emitEvent(harness.Event{
			Type:       harness.EventToolStart,
			SessionID:  sid,
			ToolCallID: ev.ToolCallID,
			ToolName:   ev.ToolName,
			ToolLabel:  ev.ToolLabel,
			ToolArgs:   ev.Args,
		})
	case agent.ToolExecutionUpdateEvent:
		s.emitEvent(harness.Event{
			Type:       harness.EventToolUpdate,
			SessionID:  sid,
			ToolCallID: ev.ToolCallID,
			ToolName:   ev.ToolName,
			ToolArgs:   ev.Args,
			ToolResult: ev.PartialResult.Text(),
		})
	case agent.ToolExecutionEndEvent:
		s.emitEvent(harness.Event{
			Type:        harness.EventToolEnd,
			SessionID:   sid,
			ToolCallID:  ev.ToolCallID,
			ToolName:    ev.ToolName,
			ToolResult:  ev.Result.Text(),
			ToolIsError: ev.IsError,
			DurationMs:  ev.DurationMs,
		})
	case agent.BashExecutionUpdateEvent:
		var bid string
		if ev.ID != nil {
			bid = *ev.ID
		}
		s.emitEvent(harness.Event{Type: harness.EventBashUpdate, SessionID: sid, BashID: bid, BashDelta: ev.Delta})
	case agent.QueueUpdateEvent:
		s.emitEvent(harness.Event{Type: harness.EventQueueUpdate, SessionID: sid, Steering: ev.Steering, FollowUp: ev.FollowUp})
	case agent.CompactionStartEvent:
		s.emitEvent(harness.Event{Type: harness.EventCompactionStart, SessionID: sid, Reason: ev.Reason})
	case agent.CompactionEndEvent:
		s.emitEvent(harness.Event{Type: harness.EventCompactionEnd, SessionID: sid, Aborted: ev.Aborted})
	case agent.SessionInfoChangedEvent:
		s.emitEvent(harness.Event{Type: harness.EventSessionInfo, SessionID: sid, SessionName: ev.Name})
	}
}

func encodePiGImages(images []harness.ImageInput) []ai.ImageContent {
	if len(images) == 0 {
		return nil
	}
	out := make([]ai.ImageContent, 0, len(images))
	for _, img := range images {
		mime := img.MIMEType
		if mime == "" {
			mime = "image/jpeg"
		}
		out = append(out, ai.ImageContent{
			Data:     base64.StdEncoding.EncodeToString(img.Data),
			MimeType: mime,
		})
	}
	return out
}

func modelSpec(provider, model, fallback string) string {
	provider = strings.TrimSpace(provider)
	model = strings.TrimSpace(model)
	switch {
	case provider != "" && model != "":
		return provider + "/" + model
	case model != "":
		return model
	default:
		return strings.TrimSpace(fallback)
	}
}

// uiBridge implements PiG's extension.UIContext by embedding NoopUIContext and
// translating interactive dialogs and status/toast notifications into
// harness.EventUIRequest events answered via Session.RespondUI.
type uiBridge struct {
	extension.UIContext
	emit func(harness.Event)

	nextID  atomic.Uint64
	mu      sync.Mutex
	pending map[string]chan harness.UIResponse
}

func newUIBridge(emit func(harness.Event)) *uiBridge {
	return &uiBridge{
		UIContext: extension.NoopUIContext,
		emit:      emit,
		pending:   make(map[string]chan harness.UIResponse),
	}
}

func (u *uiBridge) request(ctx context.Context, req harness.UIRequest) (harness.UIResponse, error) {
	id := fmt.Sprintf("ui-%d", u.nextID.Add(1))
	req.ID = id
	ch := make(chan harness.UIResponse, 1)

	u.mu.Lock()
	u.pending[id] = ch
	u.mu.Unlock()

	defer func() {
		u.mu.Lock()
		delete(u.pending, id)
		u.mu.Unlock()
	}()

	u.emit(harness.Event{Type: harness.EventUIRequest, UIRequest: &req})

	select {
	case resp, ok := <-ch:
		if !ok || resp.Cancelled {
			return resp, context.Canceled
		}
		return resp, nil
	case <-ctx.Done():
		return harness.UIResponse{ID: id, Cancelled: true}, ctx.Err()
	}
}

func (u *uiBridge) Respond(resp harness.UIResponse) error {
	u.mu.Lock()
	ch := u.pending[resp.ID]
	delete(u.pending, resp.ID)
	u.mu.Unlock()
	if ch == nil {
		return fmt.Errorf("no pending ui request %q", resp.ID)
	}
	ch <- resp
	return nil
}

func (u *uiBridge) CancelAll() {
	u.mu.Lock()
	for id, ch := range u.pending {
		close(ch)
		delete(u.pending, id)
	}
	u.mu.Unlock()
}

func (u *uiBridge) Confirm(ctx context.Context, title, message string, _ extension.ExtensionUIDialogOptions) (bool, error) {
	resp, err := u.request(ctx, harness.UIRequest{
		Method:  "confirm",
		Title:   title,
		Message: message,
	})
	if err != nil {
		return false, err
	}
	if resp.Confirmed != nil {
		return *resp.Confirmed, nil
	}
	return false, nil
}

func (u *uiBridge) Select(ctx context.Context, title string, options []string, _ extension.ExtensionUIDialogOptions) (string, error) {
	resp, err := u.request(ctx, harness.UIRequest{
		Method:  "select",
		Title:   title,
		Options: append([]string(nil), options...),
	})
	if err != nil {
		return "", err
	}
	return resp.Value, nil
}

func (u *uiBridge) Input(ctx context.Context, title, placeholder string, _ extension.ExtensionUIDialogOptions) (string, error) {
	resp, err := u.request(ctx, harness.UIRequest{
		Method:      "input",
		Title:       title,
		Placeholder: placeholder,
	})
	if err != nil {
		return "", err
	}
	return resp.Value, nil
}

func (u *uiBridge) Notify(message, kind string) {
	u.emit(harness.Event{
		Type: harness.EventUIRequest,
		UIRequest: &harness.UIRequest{
			Method:  "notify",
			Message: message,
			Kind:    kind,
		},
	})
}

func (u *uiBridge) SetStatus(key, text string) {
	u.emit(harness.Event{
		Type: harness.EventUIRequest,
		UIRequest: &harness.UIRequest{
			Method: "setStatus",
			Key:    key,
			Text:   text,
		},
	})
}

func (u *uiBridge) SetWidget(key string, content []string, _ *extension.ExtensionWidgetOptions) {
	u.emit(harness.Event{
		Type: harness.EventUIRequest,
		UIRequest: &harness.UIRequest{
			Method: "setWidget",
			Key:    key,
			Text:   strings.Join(content, "\n"),
		},
	})
}

func (u *uiBridge) SetTitle(title string) {
	u.emit(harness.Event{
		Type: harness.EventUIRequest,
		UIRequest: &harness.UIRequest{
			Method: "setTitle",
			Title:  title,
		},
	})
}
