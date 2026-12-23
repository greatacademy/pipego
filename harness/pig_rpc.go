package harness

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxRPCLineBytes = 16 * 1024 * 1024 // matches PiG's 16 MiB command/event framing limit

// RPCConfig configures a PiG / Pi 1.9.0 JSONL RPC Backend.
//
// Two transports are supported with zero external Go dependencies:
//   - Unix Socket Daemon (`SocketPath != ""`): connects to an already-running
//     `pig --mode rpc --listen <path>` server (zero cold start per voice call).
//   - Subprocess stdio (`SocketPath == ""`): launches `Command` (default "pig")
//     with `--mode rpc`, passing isolated AppHome environment variables.
type RPCConfig struct {
	// SocketPath dials an existing `pig --mode rpc --listen <path>` Unix socket
	// when non-empty. Takes precedence over Command.
	SocketPath string

	// Command is the harness executable path or binary name (default "pig";
	// also works with upstream "pi").
	Command string

	// ExtraArgs appends additional CLI flags before `--mode rpc` (e.g.
	// "--piglet", "my-agent.yaml", "--approve").
	ExtraArgs []string

	// Env appends additional KEY=VALUE environment entries for subprocess mode.
	Env []string

	// EventBuffer sizes the normalized Events() channel (default 256).
	EventBuffer int

	// CommandTimeout bounds waiting for an RPC command acknowledgement when ctx
	// has no deadline (default 30s).
	CommandTimeout time.Duration
}

// RPCBackend implements Backend using PiG / Pi's headless JSONL RPC protocol.
type RPCBackend struct {
	cfg RPCConfig
}

// NewRPCBackend returns a new PiG/Pi JSONL RPC Backend.
func NewRPCBackend(cfg RPCConfig) *RPCBackend {
	if cfg.Command == "" {
		cfg.Command = "pig"
	}
	if cfg.EventBuffer <= 0 {
		cfg.EventBuffer = 256
	}
	if cfg.CommandTimeout <= 0 {
		cfg.CommandTimeout = 30 * time.Second
	}
	return &RPCBackend{cfg: cfg}
}

// Open starts a PiG/Pi RPC subprocess or dials a `--listen` Unix socket and
// returns a live Session.
func (b *RPCBackend) Open(ctx context.Context, opts SessionOptions) (Session, error) {
	if b.cfg.SocketPath != "" {
		return openRPCSocket(ctx, b.cfg, opts)
	}
	return openRPCSubprocess(ctx, b.cfg, opts)
}

func openRPCSocket(ctx context.Context, cfg RPCConfig, opts SessionOptions) (*RPCSession, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", cfg.SocketPath)
	if err != nil {
		return nil, fmt.Errorf("dial pig rpc socket %q: %w", cfg.SocketPath, err)
	}
	sess := newRPCSession(conn, conn, conn.Close, nil, cfg)
	if err := configureOpenedRPCSession(ctx, sess, opts); err != nil {
		_ = sess.Close()
		return nil, err
	}
	return sess, nil
}

func openRPCSubprocess(ctx context.Context, cfg RPCConfig, opts SessionOptions) (*RPCSession, error) {
	home := opts.Home
	if home.RootDir != "" {
		if err := home.EnsureDirs(); err != nil {
			return nil, err
		}
	}

	args := append([]string(nil), cfg.ExtraArgs...)
	args = append(args, "--mode", "rpc")
	if opts.Provider != "" {
		args = append(args, "--provider", opts.Provider)
	}
	if opts.Model != "" {
		args = append(args, "--model", opts.Model)
	}
	if opts.SessionName != "" {
		args = append(args, "--name", opts.SessionName)
	}
	if opts.NoSession {
		args = append(args, "--no-session")
	} else {
		if home.SessionDir != "" {
			args = append(args, "--session-dir", home.SessionDir)
		}
		if opts.ResumePath != "" {
			args = append(args, "--session", opts.ResumePath)
		}
	}

	cmd := exec.Command(cfg.Command, args...) //nolint:gosec // caller-configured harness binary
	if opts.WorkDir != "" {
		cmd.Dir = opts.WorkDir
	}
	cmd.Env = mergeEnv(os.Environ(), append(home.Env(), cfg.Env...)...)
	cmd.Stderr = os.Stderr

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("pig rpc stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("pig rpc stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("start %q --mode rpc: %w", cfg.Command, err)
	}

	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waitDone)
	}()

	closeFn := func() error {
		_ = stdin.Close()
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-waitDone
		}
		return nil
	}

	sess := newRPCSession(stdout, stdin, closeFn, waitDone, cfg)
	if err := configureOpenedRPCSession(ctx, sess, opts); err != nil {
		_ = sess.Close()
		return nil, err
	}
	return sess, nil
}

func configureOpenedRPCSession(ctx context.Context, sess *RPCSession, opts SessionOptions) error {
	if opts.Provider != "" && opts.Model != "" && sess.socketMode {
		if err := sess.SetModel(ctx, opts.Provider, opts.Model); err != nil {
			return err
		}
	}
	if opts.ThinkingLevel != "" {
		if err := sess.SetThinkingLevel(ctx, opts.ThinkingLevel); err != nil {
			return err
		}
	}
	return nil
}

// RPCSession implements Session over any Pi/PiG JSONL RPC stream (stdio pipes,
// Unix domain sockets, or in-memory test pipes).
type RPCSession struct {
	reader     io.Reader
	writer     io.Writer
	closeFn    func() error
	waitDone   <-chan struct{}
	socketMode bool
	cmdTimeout time.Duration

	writeMu sync.Mutex
	nextID  atomic.Uint64

	pendingMu sync.Mutex
	pending   map[string]chan rpcResponse

	events    chan Event
	closeOnce sync.Once
	closed    chan struct{}
	readDone  chan struct{}
}

type rpcResponse struct {
	ID      string          `json:"id,omitempty"`
	Type    string          `json:"type"`
	Command string          `json:"command,omitempty"`
	Success bool            `json:"success"`
	Error   string          `json:"error,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// NewRPCSessionFromIO wraps an arbitrary reader/writer pair speaking Pi/PiG
// JSONL RPC. Useful for custom transports and deterministic unit tests.
func NewRPCSessionFromIO(r io.Reader, w io.Writer, closeFn func() error, cfg RPCConfig) *RPCSession {
	if cfg.EventBuffer <= 0 {
		cfg.EventBuffer = 256
	}
	if cfg.CommandTimeout <= 0 {
		cfg.CommandTimeout = 30 * time.Second
	}
	return newRPCSession(r, w, closeFn, nil, cfg)
}

func newRPCSession(r io.Reader, w io.Writer, closeFn func() error, waitDone <-chan struct{}, cfg RPCConfig) *RPCSession {
	s := &RPCSession{
		reader:     r,
		writer:     w,
		closeFn:    closeFn,
		waitDone:   waitDone,
		socketMode: cfg.SocketPath != "",
		cmdTimeout: cfg.CommandTimeout,
		pending:    make(map[string]chan rpcResponse),
		events:     make(chan Event, cfg.EventBuffer),
		closed:     make(chan struct{}),
		readDone:   make(chan struct{}),
	}
	go s.readLoop()
	return s
}

// Events returns the normalized stream of harness events. Closed when the RPC
// stream terminates.
func (s *RPCSession) Events() <-chan Event { return s.events }

// Close terminates the underlying RPC stream/process cleanly.
func (s *RPCSession) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.closeFn != nil {
			err = s.closeFn()
		}
		<-s.readDone
	})
	return err
}

func (s *RPCSession) call(ctx context.Context, payload map[string]any) (rpcResponse, error) {
	id := fmt.Sprintf("req-%d", s.nextID.Add(1))
	payload["id"] = id

	ch := make(chan rpcResponse, 1)
	s.pendingMu.Lock()
	select {
	case <-s.closed:
		s.pendingMu.Unlock()
		return rpcResponse{}, errors.New("rpc session closed")
	default:
		s.pending[id] = ch
	}
	s.pendingMu.Unlock()

	defer func() {
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
	}()

	raw, err := json.Marshal(payload)
	if err != nil {
		return rpcResponse{}, fmt.Errorf("marshal rpc command: %w", err)
	}
	raw = append(raw, '\n')

	s.writeMu.Lock()
	_, werr := s.writer.Write(raw)
	s.writeMu.Unlock()
	if werr != nil {
		return rpcResponse{}, fmt.Errorf("write rpc command: %w", werr)
	}

	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && s.cmdTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, s.cmdTimeout)
		defer cancel()
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return rpcResponse{}, errors.New("rpc stream closed before response")
		}
		if !resp.Success {
			return resp, fmt.Errorf("pig rpc %s failed: %s", resp.Command, resp.Error)
		}
		return resp, nil
	case <-waitCtx.Done():
		return rpcResponse{}, waitCtx.Err()
	case <-s.readDone:
		return rpcResponse{}, errors.New("rpc stream closed before response")
	}
}

func encodeRPCImages(images []ImageInput) []map[string]any {
	if len(images) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(images))
	for _, img := range images {
		mime := img.MIMEType
		if mime == "" {
			mime = "image/jpeg"
		}
		out = append(out, map[string]any{
			"type":     "image",
			"mimeType": mime,
			"data":     base64.StdEncoding.EncodeToString(img.Data),
		})
	}
	return out
}

// Prompt sends a user prompt to the harness. If the harness is already running,
// set opts.StreamingBehavior to StreamingSteer or StreamingFollowUp.
func (s *RPCSession) Prompt(ctx context.Context, text string, opts *PromptOptions) error {
	cmd := map[string]any{
		"type":    "prompt",
		"message": text,
	}
	if opts != nil {
		if len(opts.Images) > 0 {
			cmd["images"] = encodeRPCImages(opts.Images)
		}
		if opts.StreamingBehavior != "" {
			cmd["streamingBehavior"] = string(opts.StreamingBehavior)
		}
		if len(opts.Metadata) > 0 {
			cmd["metadata"] = opts.Metadata
		}
	}
	_, err := s.call(ctx, cmd)
	return err
}

// Steer injects mid-turn steering guidance into an active run.
func (s *RPCSession) Steer(ctx context.Context, text string, images []ImageInput) error {
	cmd := map[string]any{
		"type":    "steer",
		"message": text,
	}
	if len(images) > 0 {
		cmd["images"] = encodeRPCImages(images)
	}
	_, err := s.call(ctx, cmd)
	return err
}

// FollowUp queues a message to run after the active turn settles.
func (s *RPCSession) FollowUp(ctx context.Context, text string, images []ImageInput) error {
	cmd := map[string]any{
		"type":    "follow_up",
		"message": text,
	}
	if len(images) > 0 {
		cmd["images"] = encodeRPCImages(images)
	}
	_, err := s.call(ctx, cmd)
	return err
}

// Abort cancels the currently executing turn and waits for acknowledgement.
func (s *RPCSession) Abort(ctx context.Context) error {
	_, err := s.call(ctx, map[string]any{"type": "abort"})
	return err
}

// RespondUI sends an `extension_ui_response` answering a pending UIRequest.
func (s *RPCSession) RespondUI(_ context.Context, resp UIResponse) error {
	cmd := map[string]any{
		"type": "extension_ui_response",
		"id":   resp.ID,
	}
	if resp.Cancelled {
		cmd["cancelled"] = true
	} else if resp.Confirmed != nil {
		cmd["confirmed"] = *resp.Confirmed
	} else {
		cmd["value"] = resp.Value
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal ui response: %w", err)
	}
	raw = append(raw, '\n')
	s.writeMu.Lock()
	_, err = s.writer.Write(raw)
	s.writeMu.Unlock()
	return err
}

// State queries the live session state via `get_state`.
func (s *RPCSession) State(ctx context.Context) (SessionState, error) {
	resp, err := s.call(ctx, map[string]any{"type": "get_state"})
	if err != nil {
		return SessionState{}, err
	}
	var wire struct {
		SessionID           string `json:"sessionId"`
		SessionFile         string `json:"sessionFile"`
		SessionName         string `json:"sessionName"`
		ThinkingLevel       string `json:"thinkingLevel"`
		IsStreaming         bool   `json:"isStreaming"`
		IsCompacting        bool   `json:"isCompacting"`
		AutoCompaction      bool   `json:"autoCompactionEnabled"`
		SteeringMode        string `json:"steeringMode"`
		FollowUpMode        string `json:"followUpMode"`
		MessageCount        int    `json:"messageCount"`
		PendingMessageCount int    `json:"pendingMessageCount"`
		Model               *struct {
			ID       string `json:"id"`
			Provider string `json:"provider"`
		} `json:"model"`
	}
	if err := json.Unmarshal(resp.Data, &wire); err != nil {
		return SessionState{}, fmt.Errorf("decode get_state: %w", err)
	}
	st := SessionState{
		SessionID:           wire.SessionID,
		SessionFile:         wire.SessionFile,
		SessionName:         wire.SessionName,
		ThinkingLevel:       wire.ThinkingLevel,
		IsStreaming:         wire.IsStreaming,
		IsCompacting:        wire.IsCompacting,
		AutoCompaction:      wire.AutoCompaction,
		SteeringMode:        wire.SteeringMode,
		FollowUpMode:        wire.FollowUpMode,
		MessageCount:        wire.MessageCount,
		PendingMessageCount: wire.PendingMessageCount,
	}
	if wire.Model != nil {
		st.Provider = wire.Model.Provider
		st.ModelID = wire.Model.ID
	}
	return st, nil
}

// Stats queries token/cost/context usage via `get_session_stats`.
func (s *RPCSession) Stats(ctx context.Context) (SessionStats, error) {
	resp, err := s.call(ctx, map[string]any{"type": "get_session_stats"})
	if err != nil {
		return SessionStats{}, err
	}
	var wire struct {
		SessionID         string  `json:"sessionId"`
		UserMessages      int     `json:"userMessages"`
		AssistantMessages int     `json:"assistantMessages"`
		ToolCalls         int     `json:"toolCalls"`
		ToolResults       int     `json:"toolResults"`
		TotalMessages     int     `json:"totalMessages"`
		Cost              float64 `json:"cost"`
		Tokens            struct {
			Input      int64 `json:"input"`
			Output     int64 `json:"output"`
			CacheRead  int64 `json:"cacheRead"`
			CacheWrite int64 `json:"cacheWrite"`
			Total      int64 `json:"total"`
		} `json:"tokens"`
		ContextUsage *struct {
			ContextWindow int     `json:"contextWindow"`
			Percent       float64 `json:"percent"`
		} `json:"contextUsage"`
	}
	if err := json.Unmarshal(resp.Data, &wire); err != nil {
		return SessionStats{}, fmt.Errorf("decode get_session_stats: %w", err)
	}
	st := SessionStats{
		SessionID:         wire.SessionID,
		UserMessages:      wire.UserMessages,
		AssistantMessages: wire.AssistantMessages,
		ToolCalls:         wire.ToolCalls,
		ToolResults:       wire.ToolResults,
		TotalMessages:     wire.TotalMessages,
		InputTokens:       wire.Tokens.Input,
		OutputTokens:      wire.Tokens.Output,
		CacheReadTokens:   wire.Tokens.CacheRead,
		CacheWriteTokens:  wire.Tokens.CacheWrite,
		TotalTokens:       wire.Tokens.Total,
		Cost:              wire.Cost,
	}
	if wire.ContextUsage != nil {
		st.ContextWindow = wire.ContextUsage.ContextWindow
		st.ContextPercent = wire.ContextUsage.Percent
	}
	return st, nil
}

// Compact compacts the session context and returns the generated summary.
func (s *RPCSession) Compact(ctx context.Context, instructions string) (string, error) {
	cmd := map[string]any{"type": "compact"}
	if instructions != "" {
		cmd["customInstructions"] = instructions
	}
	resp, err := s.call(ctx, cmd)
	if err != nil {
		return "", err
	}
	var out struct {
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal(resp.Data, &out)
	return out.Summary, nil
}

// SetModel switches the active LLM provider/model.
func (s *RPCSession) SetModel(ctx context.Context, provider, modelID string) error {
	_, err := s.call(ctx, map[string]any{
		"type":     "set_model",
		"provider": provider,
		"modelId":  modelID,
	})
	return err
}

// SetThinkingLevel updates the session's reasoning depth.
func (s *RPCSession) SetThinkingLevel(ctx context.Context, level string) error {
	_, err := s.call(ctx, map[string]any{
		"type":  "set_thinking_level",
		"level": level,
	})
	return err
}

// Fork branches the session before entryID and returns the forked prompt text.
func (s *RPCSession) Fork(ctx context.Context, entryID string) (string, error) {
	resp, err := s.call(ctx, map[string]any{
		"type":    "fork",
		"entryId": entryID,
	})
	if err != nil {
		return "", err
	}
	var out struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(resp.Data, &out)
	return out.Text, nil
}

// SwitchSession switches the active session to the JSONL file at sessionPath.
func (s *RPCSession) SwitchSession(ctx context.Context, sessionPath string) error {
	_, err := s.call(ctx, map[string]any{
		"type":        "switch_session",
		"sessionPath": sessionPath,
	})
	return err
}

func (s *RPCSession) readLoop() {
	defer func() {
		s.pendingMu.Lock()
		for id, ch := range s.pending {
			close(ch)
			delete(s.pending, id)
		}
		s.pendingMu.Unlock()
		close(s.events)
		close(s.readDone)
	}()

	br := bufio.NewReaderSize(s.reader, 64*1024)
	for {
		line, err := readLineBounded(br, maxRPCLineBytes)
		if len(line) > 0 {
			s.handleLine(line)
		}
		if err != nil {
			return
		}
	}
}

func readLineBounded(br *bufio.Reader, limit int) ([]byte, error) {
	var buf []byte
	for {
		frag, isPrefix, err := br.ReadLine()
		if len(frag) > 0 {
			if len(buf)+len(frag) > limit {
				return nil, fmt.Errorf("rpc line exceeds %d bytes", limit)
			}
			buf = append(buf, frag...)
		}
		if err != nil {
			return buf, err
		}
		if !isPrefix {
			return buf, nil
		}
	}
}

func (s *RPCSession) handleLine(line []byte) {
	var header struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}
	if json.Unmarshal(line, &header) != nil {
		return
	}
	if header.Type == "response" {
		var resp rpcResponse
		if json.Unmarshal(line, &resp) == nil && resp.ID != "" {
			s.pendingMu.Lock()
			ch := s.pending[resp.ID]
			delete(s.pending, resp.ID)
			s.pendingMu.Unlock()
			if ch != nil {
				ch <- resp
			}
		}
		return
	}

	for _, ev := range decodeRPCEvents(header.Type, line) {
		select {
		case s.events <- ev:
		case <-s.closed:
			return
		}
	}
}

func decodeRPCEvents(msgType string, raw []byte) []Event {
	rawCopy := append(json.RawMessage(nil), raw...)

	switch msgType {
	case "agent_start":
		return []Event{{Type: EventAgentStart, Raw: rawCopy}}
	case "agent_end":
		var m struct {
			WillRetry bool `json:"willRetry"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventAgentEnd, WillRetry: m.WillRetry, Raw: rawCopy}}
	case "agent_settled":
		var m struct {
			Aborted bool `json:"aborted"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventAgentSettled, Aborted: m.Aborted, Raw: rawCopy}}
	case "turn_start":
		return []Event{{Type: EventTurnStart, Raw: rawCopy}}
	case "turn_end":
		return []Event{{Type: EventTurnEnd, Raw: rawCopy}}
	case "message_update":
		var m struct {
			AssistantMessageEvent struct {
				Type    string `json:"type"`
				Delta   string `json:"delta"`
				Content string `json:"content"`
				Error   *struct {
					ErrorMessage string `json:"errorMessage"`
				} `json:"error"`
			} `json:"assistantMessageEvent"`
		}
		if json.Unmarshal(raw, &m) != nil {
			return nil
		}
		ame := m.AssistantMessageEvent
		switch ame.Type {
		case "text_start":
			return []Event{{Type: EventTextStart, Raw: rawCopy}}
		case "text_delta":
			return []Event{{Type: EventTextDelta, Text: ame.Delta, Raw: rawCopy}}
		case "text_end":
			return []Event{{Type: EventTextEnd, Text: ame.Content, Raw: rawCopy}}
		case "thinking_start":
			return []Event{{Type: EventThinkingStart, Raw: rawCopy}}
		case "thinking_delta":
			return []Event{{Type: EventThinkingDelta, Thinking: ame.Delta, Raw: rawCopy}}
		case "thinking_end":
			return []Event{{Type: EventThinkingEnd, Thinking: ame.Content, Raw: rawCopy}}
		case "error":
			errMsg := "assistant stream error"
			if ame.Error != nil && ame.Error.ErrorMessage != "" {
				errMsg = ame.Error.ErrorMessage
			}
			return []Event{{Type: EventError, Error: errMsg, Raw: rawCopy}}
		}
		return nil
	case "message_end":
		// PiG reports provider/credential errors on the finalized assistant
		// message (`stopReason == "error"` + `errorMessage`) rather than failing
		// the `prompt` command response. Surface those explicitly as EventError.
		var m struct {
			Message struct {
				Role         string `json:"role"`
				StopReason   string `json:"stopReason"`
				ErrorMessage string `json:"errorMessage"`
			} `json:"message"`
		}
		if json.Unmarshal(raw, &m) == nil && m.Message.Role == "assistant" && m.Message.StopReason == "error" {
			errMsg := m.Message.ErrorMessage
			if errMsg == "" {
				errMsg = "assistant turn failed"
			}
			return []Event{{Type: EventError, Error: errMsg, Raw: rawCopy}}
		}
		return nil
	case "tool_execution_start":
		var m struct {
			ToolCallID string          `json:"toolCallId"`
			ToolName   string          `json:"toolName"`
			ToolLabel  string          `json:"toolLabel"`
			Args       json.RawMessage `json:"args"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{
			Type:       EventToolStart,
			ToolCallID: m.ToolCallID,
			ToolName:   m.ToolName,
			ToolLabel:  m.ToolLabel,
			ToolArgs:   m.Args,
			Raw:        rawCopy,
		}}
	case "tool_execution_update":
		var m struct {
			ToolCallID    string          `json:"toolCallId"`
			ToolName      string          `json:"toolName"`
			Args          json.RawMessage `json:"args"`
			PartialResult json.RawMessage `json:"partialResult"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{
			Type:       EventToolUpdate,
			ToolCallID: m.ToolCallID,
			ToolName:   m.ToolName,
			ToolArgs:   m.Args,
			ToolResult: extractToolResultText(m.PartialResult),
			Raw:        rawCopy,
		}}
	case "tool_execution_end":
		var m struct {
			ToolCallID string          `json:"toolCallId"`
			ToolName   string          `json:"toolName"`
			Result     json.RawMessage `json:"result"`
			IsError    bool            `json:"isError"`
			DurationMs *int64          `json:"durationMs"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{
			Type:        EventToolEnd,
			ToolCallID:  m.ToolCallID,
			ToolName:    m.ToolName,
			ToolResult:  extractToolResultText(m.Result),
			ToolIsError: m.IsError,
			DurationMs:  m.DurationMs,
			Raw:         rawCopy,
		}}
	case "bash_execution_update":
		var m struct {
			ID    string `json:"id"`
			Delta string `json:"delta"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventBashUpdate, BashID: m.ID, BashDelta: m.Delta, Raw: rawCopy}}
	case "queue_update":
		var m struct {
			Steering []string `json:"steering"`
			FollowUp []string `json:"followUp"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventQueueUpdate, Steering: m.Steering, FollowUp: m.FollowUp, Raw: rawCopy}}
	case "compaction_start":
		var m struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventCompactionStart, Reason: m.Reason, Raw: rawCopy}}
	case "compaction_end":
		var m struct {
			Aborted bool `json:"aborted"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventCompactionEnd, Aborted: m.Aborted, Raw: rawCopy}}
	case "session_info_changed":
		var m struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(raw, &m)
		return []Event{{Type: EventSessionInfo, SessionName: m.Name, Raw: rawCopy}}
	case "extension_ui_request":
		var req UIRequest
		_ = json.Unmarshal(raw, &req)
		return []Event{{Type: EventUIRequest, UIRequest: &req, Raw: rawCopy}}
	case "extension_error", "error":
		var m struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &m)
		msg := m.Error
		if msg == "" {
			msg = m.Message
		}
		if msg == "" {
			msg = string(raw)
		}
		return []Event{{Type: EventError, Error: msg, Raw: rawCopy}}
	default:
		return nil
	}
}

func extractToolResultText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var obj struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(raw, &obj) == nil && len(obj.Content) > 0 {
		var parts []string
		for _, c := range obj.Content {
			if c.Text != "" {
				parts = append(parts, c.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

func mergeEnv(base []string, overrides ...string) []string {
	if len(overrides) == 0 {
		return base
	}
	overrideKeys := make(map[string]struct{}, len(overrides))
	for _, kv := range overrides {
		if k, _, ok := strings.Cut(kv, "="); ok {
			overrideKeys[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		if k, _, ok := strings.Cut(kv, "="); ok {
			if _, replaced := overrideKeys[k]; replaced {
				continue
			}
		}
		out = append(out, kv)
	}
	out = append(out, overrides...)
	return out
}
