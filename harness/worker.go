package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/greatacademy/pipego/llm"
	"github.com/greatacademy/pipego/worker"
)

// Job names exposed by Worker over PipeGo's WorkerBus Job RPC.
const (
	JobRun    = "agent.run"
	JobSteer  = "agent.steer"
	JobCancel = "agent.cancel"
	JobStatus = "agent.status"
)

// TaskRequest is the Job RPC payload for JobRun.
type TaskRequest struct {
	Task     string         `json:"task"`
	Images   []ImageInput   `json:"images,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// SteerRequest is the Job RPC payload for JobSteer.
type SteerRequest struct {
	Message string `json:"message"`
}

// TaskUpdate is a streaming milestone emitted during JobRun so the fast
// foreground voice pipeline and client UI can track background progress.
type TaskUpdate struct {
	Phase       string          `json:"phase"` // started, tool_start, tool_update, tool_end, thinking, text_delta, ui_request, settled, error
	Summary     string          `json:"summary,omitempty"`
	ToolCallID  string          `json:"tool_call_id,omitempty"`
	ToolName    string          `json:"tool_name,omitempty"`
	ToolOutput  string          `json:"tool_output,omitempty"`
	ToolIsError bool            `json:"tool_is_error,omitempty"`
	UIRequest   *UIRequest      `json:"ui_request,omitempty"`
	Aborted     bool            `json:"aborted,omitempty"`
	Error       string          `json:"error,omitempty"`
	Raw         json.RawMessage `json:"raw,omitempty"`
}

// TaskResult is the final payload returned by JobRun once the harness settles.
type TaskResult struct {
	Reply     string `json:"reply"`
	Aborted   bool   `json:"aborted,omitempty"`
	ToolCalls int    `json:"tool_calls"`
	Error     string `json:"error,omitempty"`
}

// WorkerConfig configures a Mode B asynchronous harness Worker.
type WorkerConfig struct {
	// Name is the WorkerRegistry name (default "harness").
	Name string

	// OnEvent optionally observes every raw harness Event (for example to push
	// rich `agent.*` messages onto a shared RTVI / UI channel).
	OnEvent func(Event)

	// CloseSessionOnStop closes the Session when Worker.Stop runs.
	CloseSessionOnStop bool
}

// Worker implements Mode B: an asynchronous PipeGo worker.Worker that executes
// long-horizon tasks on a harness Session while streaming progress updates over
// PipeGo's WorkerBus to a fast foreground voice pipeline.
type Worker struct {
	*worker.BaseWorker

	session Session
	cfg     WorkerConfig

	mu          sync.Mutex
	activeTask  string
	subscribers map[uint64]chan Event
	nextSubID   uint64

	stopOnce sync.Once
	stopCh   chan struct{}
	pumpDone chan struct{}
}

// NewWorker creates a Mode B asynchronous harness Worker wrapping session.
func NewWorker(session Session, cfg WorkerConfig) *Worker {
	if cfg.Name == "" {
		cfg.Name = "harness"
	}
	w := &Worker{
		BaseWorker:  worker.NewBaseWorker(cfg.Name),
		session:     session,
		cfg:         cfg,
		subscribers: make(map[uint64]chan Event),
		stopCh:      make(chan struct{}),
		pumpDone:    make(chan struct{}),
	}
	w.RegisterJob(JobRun, w.handleRunJob)
	w.RegisterJob(JobSteer, w.handleSteerJob)
	w.RegisterJob(JobCancel, w.handleCancelJob)
	w.RegisterJob(JobStatus, w.handleStatusJob)
	return w
}

// Session returns the underlying harness Session.
func (w *Worker) Session() Session { return w.session }

// Run starts the bus loop and fans out harness events until ctx is cancelled or
// Stop is called.
func (w *Worker) Run(ctx context.Context) error {
	go w.pumpEvents(ctx)
	err := w.BaseWorker.Run(ctx)
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.pumpDone
	return err
}

// Stop halts the worker and optionally closes the harness Session.
func (w *Worker) Stop(ctx context.Context) error {
	w.stopOnce.Do(func() { close(w.stopCh) })
	if w.cfg.CloseSessionOnStop && w.session != nil {
		_ = w.session.Close()
	}
	return w.BaseWorker.Stop(ctx)
}

func (w *Worker) subscribe() (uint64, chan Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nextSubID++
	id := w.nextSubID
	ch := make(chan Event, 128)
	w.subscribers[id] = ch
	return id, ch
}

func (w *Worker) unsubscribe(id uint64) {
	w.mu.Lock()
	if ch, ok := w.subscribers[id]; ok {
		delete(w.subscribers, id)
		close(ch)
	}
	w.mu.Unlock()
}

func (w *Worker) pumpEvents(ctx context.Context) {
	defer close(w.pumpDone)
	if w.session == nil {
		return
	}
	events := w.session.Events()
	for {
		select {
		case <-w.stopCh:
			return
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			if w.cfg.OnEvent != nil {
				w.cfg.OnEvent(ev)
			}
			w.mu.Lock()
			for _, ch := range w.subscribers {
				select {
				case ch <- ev:
				default:
				}
			}
			w.mu.Unlock()
		}
	}
}

func (w *Worker) handleRunJob(ctx context.Context, jc *worker.JobContext, payload any) (any, error) {
	if w.session == nil {
		return nil, errors.New("harness session is nil")
	}
	var req TaskRequest
	switch v := payload.(type) {
	case TaskRequest:
		req = v
	case *TaskRequest:
		if v != nil {
			req = *v
		}
	case string:
		req.Task = v
	default:
		if err := decodeMap(payload, &req); err != nil {
			return nil, fmt.Errorf("decode task request: %w", err)
		}
	}
	req.Task = strings.TrimSpace(req.Task)
	if req.Task == "" {
		return nil, errors.New("task is required")
	}

	subID, subCh := w.subscribe()
	defer w.unsubscribe(subID)

	w.mu.Lock()
	w.activeTask = req.Task
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.activeTask = ""
		w.mu.Unlock()
	}()

	_ = jc.Emit(ctx, TaskUpdate{Phase: "started", Summary: req.Task})

	if err := w.session.Prompt(ctx, req.Task, &PromptOptions{
		Images:   req.Images,
		Metadata: req.Metadata,
	}); err != nil {
		return nil, err
	}

	var (
		reply     strings.Builder
		toolCalls int
		lastErr   string
		aborted   bool
	)

	for {
		select {
		case <-ctx.Done():
			_ = w.session.Abort(context.Background())
			return TaskResult{Reply: reply.String(), Aborted: true, ToolCalls: toolCalls, Error: ctx.Err().Error()}, ctx.Err()
		case <-w.stopCh:
			return TaskResult{Reply: reply.String(), Aborted: true, ToolCalls: toolCalls}, nil
		case ev, ok := <-subCh:
			if !ok {
				return TaskResult{Reply: reply.String(), ToolCalls: toolCalls, Error: lastErr}, nil
			}
			switch ev.Type {
			case EventTextDelta:
				reply.WriteString(ev.Text)
				_ = jc.Emit(ctx, TaskUpdate{Phase: "text_delta", Summary: ev.Text})
			case EventThinkingDelta:
				_ = jc.Emit(ctx, TaskUpdate{Phase: "thinking", Summary: ev.Thinking})
			case EventToolStart:
				toolCalls++
				label := ev.ToolLabel
				if label == "" {
					label = ev.ToolName
				}
				_ = jc.Emit(ctx, TaskUpdate{
					Phase:      "tool_start",
					Summary:    "running " + label,
					ToolCallID: ev.ToolCallID,
					ToolName:   ev.ToolName,
				})
			case EventToolUpdate:
				_ = jc.Emit(ctx, TaskUpdate{
					Phase:      "tool_update",
					ToolCallID: ev.ToolCallID,
					ToolName:   ev.ToolName,
					ToolOutput: ev.ToolResult,
				})
			case EventToolEnd:
				_ = jc.Emit(ctx, TaskUpdate{
					Phase:       "tool_end",
					ToolCallID:  ev.ToolCallID,
					ToolName:    ev.ToolName,
					ToolOutput:  ev.ToolResult,
					ToolIsError: ev.ToolIsError,
				})
			case EventUIRequest:
				_ = jc.Emit(ctx, TaskUpdate{
					Phase:     "ui_request",
					UIRequest: ev.UIRequest,
				})
			case EventError:
				lastErr = ev.Error
				_ = jc.Emit(ctx, TaskUpdate{Phase: "error", Error: ev.Error})
			case EventAgentSettled:
				aborted = ev.Aborted
				_ = jc.Emit(ctx, TaskUpdate{Phase: "settled", Aborted: aborted})
				return TaskResult{
					Reply:     strings.TrimSpace(reply.String()),
					Aborted:   aborted,
					ToolCalls: toolCalls,
					Error:     lastErr,
				}, nil
			case EventAgentStart, EventAgentEnd, EventTurnStart, EventTurnEnd,
				EventTextStart, EventTextEnd, EventThinkingStart, EventThinkingEnd,
				EventBashUpdate, EventQueueUpdate, EventCompactionStart, EventCompactionEnd,
				EventSessionInfo:
			}
		}
	}
}

func (w *Worker) handleSteerJob(ctx context.Context, _ *worker.JobContext, payload any) (any, error) {
	if w.session == nil {
		return nil, errors.New("harness session is nil")
	}
	var req SteerRequest
	if s, ok := payload.(string); ok {
		req.Message = s
	} else if err := decodeMap(payload, &req); err != nil {
		return nil, err
	}
	if err := w.session.Steer(ctx, req.Message, nil); err != nil {
		return nil, err
	}
	return map[string]any{"steered": true}, nil
}

func (w *Worker) handleCancelJob(ctx context.Context, _ *worker.JobContext, _ any) (any, error) {
	if w.session == nil {
		return nil, errors.New("harness session is nil")
	}
	if err := w.session.Abort(ctx); err != nil {
		return nil, err
	}
	return map[string]any{"aborted": true}, nil
}

func (w *Worker) handleStatusJob(ctx context.Context, _ *worker.JobContext, _ any) (any, error) {
	if w.session == nil {
		return nil, errors.New("harness session is nil")
	}
	st, err := w.session.State(ctx)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	active := w.activeTask
	w.mu.Unlock()
	return map[string]any{
		"active_task": active,
		"state":       st,
	}, nil
}

// DelegationOptions configures the foreground voice LLM tools that delegate
// long-horizon work to a Mode B Worker.
type DelegationOptions struct {
	// OnUpdate receives streaming TaskUpdate milestones from the background
	// harness (e.g. to push `agent.task.status` over RTVI or trigger speech).
	OnUpdate func(TaskUpdate)

	// OnComplete is invoked when an asynchronous background task finishes.
	OnComplete func(TaskResult, error)

	// Async launches `dispatch_agent_task` in the background so the fast voice
	// LLM immediately acknowledges the user and keeps conversing while the
	// harness executes. When false, the tool waits for the task result inline.
	Async bool
}

// NewDelegationTools builds 4 llm.Tool definitions (`dispatch_agent_task`,
// `steer_agent_task`, `get_agent_task_status`, `cancel_agent_task`) backed by
// PipeGo's WorkerBus Job RPC to targetWorker.
func NewDelegationTools(caller *worker.BaseWorker, targetWorker string, opts DelegationOptions) []llm.Tool {
	if targetWorker == "" {
		targetWorker = "harness"
	}

	emitUpdate := func(raw any) {
		if opts.OnUpdate == nil {
			return
		}
		switch u := raw.(type) {
		case TaskUpdate:
			opts.OnUpdate(u)
		default:
			var parsed TaskUpdate
			if decodeMap(raw, &parsed) == nil {
				opts.OnUpdate(parsed)
			}
		}
	}

	dispatch := llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "dispatch_agent_task",
			Description: "Delegate a multi-step coding, file, shell, or research task to the background agent harness.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task": map[string]any{
						"type":        "string",
						"description": "Clear instruction for the background agent harness to execute.",
					},
				},
				"required": []string{"task"},
			},
		},
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			task, _ := args["task"].(string)
			if strings.TrimSpace(task) == "" {
				return nil, errors.New("task argument is required")
			}
			if opts.Async {
				go func() {
					res, err := caller.CallJob(context.Background(), targetWorker, JobRun, TaskRequest{Task: task}, emitUpdate)
					var tr TaskResult
					if err == nil {
						if typed, ok := res.Payload.(TaskResult); ok {
							tr = typed
						} else {
							_ = decodeMap(res.Payload, &tr)
						}
					}
					if opts.OnComplete != nil {
						opts.OnComplete(tr, err)
					}
				}()
				return map[string]any{
					"status":  "dispatched",
					"worker":  targetWorker,
					"message": "Task started in background; you can keep talking to the user or steer/cancel it anytime.",
				}, nil
			}
			res, err := caller.CallJob(ctx, targetWorker, JobRun, TaskRequest{Task: task}, emitUpdate)
			if err != nil {
				return nil, err
			}
			return res.Payload, nil
		},
	}

	steer := llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "steer_agent_task",
			Description: "Inject a mid-flight course correction into the currently running background agent task.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"message": map[string]any{
						"type":        "string",
						"description": "Updated instruction or constraint to steer the running agent.",
					},
				},
				"required": []string{"message"},
			},
		},
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			msg, _ := args["message"].(string)
			res, err := caller.CallJob(ctx, targetWorker, JobSteer, SteerRequest{Message: msg}, nil)
			if err != nil {
				return nil, err
			}
			return res.Payload, nil
		},
	}

	status := llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "get_agent_task_status",
			Description: "Inspect the current state and active task of the background agent harness.",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		},
		Handler: func(ctx context.Context, _ map[string]any) (any, error) {
			res, err := caller.CallJob(ctx, targetWorker, JobStatus, nil, nil)
			if err != nil {
				return nil, err
			}
			return res.Payload, nil
		},
	}

	cancel := llm.Tool{
		Schema: llm.ToolSchema{
			Name:        "cancel_agent_task",
			Description: "Abort the currently executing background agent task immediately.",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		},
		Handler: func(ctx context.Context, _ map[string]any) (any, error) {
			res, err := caller.CallJob(ctx, targetWorker, JobCancel, nil, nil)
			if err != nil {
				return nil, err
			}
			return res.Payload, nil
		},
	}

	return []llm.Tool{dispatch, steer, status, cancel}
}

// RegisterDelegationTools registers all 4 Mode B delegation tools on lctx.
func RegisterDelegationTools(lctx *llm.Context, caller *worker.BaseWorker, targetWorker string, opts DelegationOptions) {
	if lctx == nil {
		return
	}
	for _, tool := range NewDelegationTools(caller, targetWorker, opts) {
		lctx.RegisterTool(tool)
	}
}
