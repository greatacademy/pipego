package worker

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/greatacademy/pipego/libs/bus"
)

// RunnerOption configures a WorkerRunner.
type RunnerOption func(*WorkerRunner)

// WithBus configures a custom WorkerBus (defaults to an in-process AsyncQueueBus).
func WithBus(wb bus.WorkerBus) RunnerOption {
	return func(r *WorkerRunner) { r.bus = wb }
}

// WithAutoEnd controls whether Run exits automatically once all registered
// workers finish (default true). Set false for long-lived servers.
func WithAutoEnd(autoEnd bool) RunnerOption {
	return func(r *WorkerRunner) { r.autoEnd = autoEnd }
}

// WithHandleSignals enables graceful shutdown on SIGINT and SIGTERM.
func WithHandleSignals(handle bool) RunnerOption {
	return func(r *WorkerRunner) { r.handleSignals = handle }
}

// WorkerRunner orchestrates the lifecycle of one or more Workers over a shared bus.
type WorkerRunner struct {
	bus           bus.WorkerBus
	registry      *Registry
	autoEnd       bool
	handleSignals bool

	mu      sync.Mutex
	workers []Worker
}

// NewRunner creates a WorkerRunner with the given options.
func NewRunner(opts ...RunnerOption) *WorkerRunner {
	r := &WorkerRunner{
		registry: NewRegistry(),
		autoEnd:  true,
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.bus == nil {
		r.bus = bus.NewAsyncQueueBus()
	}
	return r
}

// Bus returns the runner's shared WorkerBus.
func (r *WorkerRunner) Bus() bus.WorkerBus { return r.bus }

// Registry returns the runner's WorkerRegistry.
func (r *WorkerRunner) Registry() *Registry { return r.registry }

// AddWorkers attaches workers to the runner's shared bus and registry.
func (r *WorkerRunner) AddWorkers(workers ...Worker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range workers {
		w.Attach(r.bus, r.registry)
		r.workers = append(r.workers, w)
	}
}

// Run starts the shared bus and all added workers, blocking until completion or cancellation.
func (r *WorkerRunner) Run(ctx context.Context) error {
	runCtx := ctx
	var stopSignals context.CancelFunc
	if r.handleSignals {
		runCtx, stopSignals = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stopSignals()
	}

	if err := r.bus.Start(runCtx); err != nil {
		return err
	}
	defer func() { _ = r.bus.Stop(context.Background()) }()

	r.mu.Lock()
	workers := append([]Worker(nil), r.workers...)
	r.mu.Unlock()

	errCh := make(chan error, len(workers))
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(wk Worker) {
			defer wg.Done()
			if err := wk.Run(runCtx); err != nil {
				errCh <- err
			}
		}(w)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	if r.autoEnd {
		select {
		case <-done:
		case <-runCtx.Done():
			for _, w := range workers {
				_ = w.Stop(context.Background())
			}
			<-done
		}
	} else {
		<-runCtx.Done()
		for _, w := range workers {
			_ = w.Stop(context.Background())
		}
		<-done
	}

	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}
