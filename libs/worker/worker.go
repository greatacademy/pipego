package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/greatacademy/pipego/libs/bus"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

var nextJobID atomic.Uint64

// Worker is a top-level runnable unit managed by a WorkerRunner.
type Worker interface {
	Name() string
	Attach(wb bus.WorkerBus, reg *Registry)
	Run(ctx context.Context) error
	Stop(ctx context.Context) error
}

// JobResult holds the final outcome of a cross-worker job invocation.
type JobResult struct {
	Worker  string
	JobID   string
	Payload any
	Err     error
}

// JobContext is passed to a registered JobHandler so it can emit streaming updates.
type JobContext struct {
	JobID  string
	Source string
	emit   func(ctx context.Context, update any) error
}

// Emit sends an intermediate streaming update back to the caller of this job.
func (jc *JobContext) Emit(ctx context.Context, update any) error {
	if jc.emit == nil {
		return nil
	}
	return jc.emit(ctx, update)
}

// JobHandler executes an incoming job request and returns a result payload.
type JobHandler func(ctx context.Context, jc *JobContext, payload any) (any, error)

type pendingJob struct {
	updates chan any
	result  chan JobResult
}

type jobResultWire struct {
	Payload any
	ErrMsg  string
}

// BaseWorker implements bus subscription, readiness signaling, and Job RPC.
type BaseWorker struct {
	name string

	mu       sync.Mutex
	bus      bus.WorkerBus
	registry *Registry
	unsub    func()
	jobs     map[string]JobHandler
	pending  map[string]*pendingJob
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewBaseWorker constructs a BaseWorker with the given unique name.
func NewBaseWorker(name string) *BaseWorker {
	return &BaseWorker{
		name:    name,
		jobs:    make(map[string]JobHandler),
		pending: make(map[string]*pendingJob),
	}
}

// Name returns the worker's name.
func (w *BaseWorker) Name() string { return w.name }

// Attach wires the shared WorkerBus and Registry into this worker.
func (w *BaseWorker) Attach(wb bus.WorkerBus, reg *Registry) {
	w.mu.Lock()
	w.bus = wb
	w.registry = reg
	w.mu.Unlock()
}

// Bus returns the attached WorkerBus.
func (w *BaseWorker) Bus() bus.WorkerBus {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bus
}

// Registry returns the attached Registry.
func (w *BaseWorker) Registry() *Registry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.registry
}

// RegisterJob exposes handler under jobName for other workers to invoke via CallJob.
func (w *BaseWorker) RegisterJob(jobName string, handler JobHandler) {
	w.mu.Lock()
	w.jobs[jobName] = handler
	w.mu.Unlock()
}

// StartBus subscribes to the attached WorkerBus and announces readiness.
func (w *BaseWorker) StartBus(ctx context.Context) error {
	w.mu.Lock()
	wb := w.bus
	reg := w.registry
	w.mu.Unlock()

	if wb != nil {
		unsub := wb.Subscribe(w.name, w.handleBusMessage)
		w.mu.Lock()
		w.unsub = unsub
		w.mu.Unlock()
		if err := wb.Publish(ctx, bus.NewMessage(bus.KindWorkerReady, w.name, "", nil)); err != nil {
			return err
		}
	}
	if reg != nil {
		reg.MarkReady(w.name)
	}
	return nil
}

// StopBus unsubscribes from the bus and announces worker shutdown.
func (w *BaseWorker) StopBus(ctx context.Context) {
	w.mu.Lock()
	unsub := w.unsub
	w.unsub = nil
	wb := w.bus
	reg := w.registry
	w.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	if reg != nil {
		reg.MarkStopped(w.name)
	}
	if wb != nil {
		_ = wb.Publish(ctx, bus.NewMessage(bus.KindWorkerStopped, w.name, "", nil))
	}
	w.wg.Wait()
}

// Run runs a bus-only worker until Stop is called or ctx is canceled.
func (w *BaseWorker) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	w.mu.Lock()
	w.cancel = cancel
	w.mu.Unlock()
	defer cancel()

	if err := w.StartBus(runCtx); err != nil {
		return err
	}
	defer w.StopBus(context.Background())

	<-runCtx.Done()
	return nil
}

// Stop cancels the worker's run context.
func (w *BaseWorker) Stop(_ context.Context) error {
	w.mu.Lock()
	cancel := w.cancel
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// CallJob invokes jobName on targetWorker over the bus. Optional onUpdate
// receives intermediate streaming updates before the final JobResult is returned.
func (w *BaseWorker) CallJob(ctx context.Context, targetWorker, jobName string, payload any, onUpdate func(any)) (JobResult, error) {
	wb := w.Bus()
	if wb == nil {
		return JobResult{}, errors.New("worker is not attached to a bus")
	}

	jobID := fmt.Sprintf("%s-job-%d", w.name, nextJobID.Add(1))
	pj := &pendingJob{
		updates: make(chan any, 16),
		result:  make(chan JobResult, 1),
	}

	w.mu.Lock()
	w.pending[jobID] = pj
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		delete(w.pending, jobID)
		w.mu.Unlock()
	}()

	msg := bus.NewMessage(bus.KindJobRequest, w.name, targetWorker, payload)
	msg.JobID = jobID
	msg.JobName = jobName
	if err := wb.Publish(ctx, msg); err != nil {
		return JobResult{}, err
	}

	for {
		select {
		case u := <-pj.updates:
			if onUpdate != nil {
				onUpdate(u)
			}
		case res := <-pj.result:
			// Drain any buffered updates before returning final result.
			for {
				select {
				case u := <-pj.updates:
					if onUpdate != nil {
						onUpdate(u)
					}
				default:
					return res, res.Err
				}
			}
		case <-ctx.Done():
			cancelMsg := bus.NewMessage(bus.KindJobCancel, w.name, targetWorker, nil)
			cancelMsg.JobID = jobID
			_ = wb.Publish(context.Background(), cancelMsg)
			return JobResult{Worker: targetWorker, JobID: jobID, Err: ctx.Err()}, ctx.Err()
		}
	}
}

// CallJobGroup fans out jobName to all targetWorkers concurrently and collects their results.
func (w *BaseWorker) CallJobGroup(ctx context.Context, targets []string, jobName string, payload any) []JobResult {
	results := make([]JobResult, len(targets))
	var wg sync.WaitGroup
	for i, target := range targets {
		wg.Add(1)
		go func(idx int, tgt string) {
			defer wg.Done()
			res, err := w.CallJob(ctx, tgt, jobName, payload, nil)
			if err != nil && res.Err == nil {
				res.Err = err
			}
			results[idx] = res
		}(i, target)
	}
	wg.Wait()
	return results
}

func (w *BaseWorker) handleBusMessage(ctx context.Context, msg bus.Message) error {
	switch msg.Kind {
	case bus.KindWorkerReady:
		if reg := w.Registry(); reg != nil && msg.Source != "" {
			reg.MarkReady(msg.Source)
		}
	case bus.KindWorkerStopped:
		if reg := w.Registry(); reg != nil && msg.Source != "" {
			reg.MarkStopped(msg.Source)
		}
	case bus.KindJobRequest:
		w.dispatchJob(ctx, msg)
	case bus.KindJobUpdate:
		w.mu.Lock()
		pj := w.pending[msg.JobID]
		w.mu.Unlock()
		if pj != nil {
			select {
			case pj.updates <- msg.Payload:
			default:
			}
		}
	case bus.KindJobResult:
		w.mu.Lock()
		pj := w.pending[msg.JobID]
		w.mu.Unlock()
		if pj != nil {
			res := JobResult{Worker: msg.Source, JobID: msg.JobID}
			if wire, ok := msg.Payload.(jobResultWire); ok {
				res.Payload = wire.Payload
				if wire.ErrMsg != "" {
					res.Err = errors.New(wire.ErrMsg)
				}
			} else {
				res.Payload = msg.Payload
			}
			select {
			case pj.result <- res:
			default:
			}
		}
	case bus.KindFrame, bus.KindJobCancel,
		bus.KindUIEvent, bus.KindUIStateUpdate, bus.KindUIAction, bus.KindUIToast:
		// Handled by specialized workers, UI channels, or bridges.
	}
	return nil
}

func (w *BaseWorker) dispatchJob(ctx context.Context, msg bus.Message) {
	w.mu.Lock()
	handler := w.jobs[msg.JobName]
	wb := w.bus
	w.mu.Unlock()

	if handler == nil {
		if wb != nil {
			reply := bus.NewMessage(bus.KindJobResult, w.name, msg.Source, jobResultWire{
				ErrMsg: fmt.Sprintf("unknown job %q on worker %q", msg.JobName, w.name),
			})
			reply.JobID = msg.JobID
			_ = wb.Publish(ctx, reply)
		}
		return
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		jc := &JobContext{
			JobID:  msg.JobID,
			Source: msg.Source,
			emit: func(ectx context.Context, update any) error {
				if wb == nil {
					return nil
				}
				um := bus.NewMessage(bus.KindJobUpdate, w.name, msg.Source, update)
				um.JobID = msg.JobID
				return wb.Publish(ectx, um)
			},
		}
		out, err := handler(ctx, jc, msg.Payload)
		if wb != nil {
			wire := jobResultWire{Payload: out}
			if err != nil {
				wire.ErrMsg = err.Error()
			}
			reply := bus.NewMessage(bus.KindJobResult, w.name, msg.Source, wire)
			reply.JobID = msg.JobID
			_ = wb.Publish(ctx, reply)
		}
	}()
}

// PipelineWorker wraps a Pipeline as a runnable Worker.
type PipelineWorker struct {
	*BaseWorker
	pipeline   *pipeline.Pipeline
	startFrame *frames.StartFrame
}

// NewPipelineWorker constructs a PipelineWorker around p.
func NewPipelineWorker(name string, p *pipeline.Pipeline, startFrame *frames.StartFrame) *PipelineWorker {
	return &PipelineWorker{
		BaseWorker: NewBaseWorker(name),
		pipeline:   p,
		startFrame: startFrame,
	}
}

// Pipeline returns the underlying Pipeline.
func (pw *PipelineWorker) Pipeline() *pipeline.Pipeline { return pw.pipeline }

// QueueFrame pushes a frame into the wrapped pipeline.
func (pw *PipelineWorker) QueueFrame(ctx context.Context, f frames.Frame, dir pipeline.Direction) error {
	return pw.pipeline.QueueFrame(ctx, f, dir)
}

// Run attaches to the bus and executes the wrapped pipeline until completion or cancellation.
func (pw *PipelineWorker) Run(ctx context.Context) error {
	if err := pw.StartBus(ctx); err != nil {
		return err
	}
	defer pw.StopBus(context.Background())
	return pw.pipeline.Run(ctx, pw.startFrame)
}

// Stop stops the wrapped pipeline and base worker.
func (pw *PipelineWorker) Stop(ctx context.Context) error {
	_ = pw.BaseWorker.Stop(ctx)
	return pw.pipeline.Stop(ctx)
}
