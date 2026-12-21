package worker_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
	"github.com/greatacademy/pipego/libs/worker"
)

func TestPipelineWorkerWithRunnerAutoEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := make(chan string, 1)
		proc := pipeline.FuncProcessor("Echo", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
			if tf, ok := f.(*frames.TextFrame); ok {
				got <- tf.Text
			}
			return bp.PushFrame(ctx, f, dir)
		})

		p := pipeline.New(proc)
		pw := worker.NewPipelineWorker("bot", p, nil)
		runner := worker.NewRunner(worker.WithAutoEnd(true))
		runner.AddWorkers(pw)

		runner.Registry().Watch("bot", func() {
			go func() {
				_ = pw.QueueFrame(t.Context(), frames.NewTextFrame("hello-worker"), pipeline.Downstream)
				_ = pw.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
			}()
		})

		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("runner.Run: %v", err)
		}

		if text := <-got; text != "hello-worker" {
			t.Fatalf("got = %q, want = %q", text, "hello-worker")
		}
	})
}

func TestCrossWorkerJobRPCAndFanOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller := worker.NewBaseWorker("caller")
		expertA := worker.NewBaseWorker("expert-a")
		expertB := worker.NewBaseWorker("expert-b")

		expertA.RegisterJob("analyze", func(ctx context.Context, jc *worker.JobContext, payload any) (any, error) {
			_ = jc.Emit(ctx, "step-1")
			return fmt.Sprintf("A(%v)", payload), nil
		})
		expertB.RegisterJob("analyze", func(_ context.Context, _ *worker.JobContext, payload any) (any, error) {
			return fmt.Sprintf("B(%v)", payload), nil
		})

		runner := worker.NewRunner(worker.WithAutoEnd(false))
		runner.AddWorkers(caller, expertA, expertB)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()

		ready := make(chan struct{}, 3)
		for _, name := range []string{"caller", "expert-a", "expert-b"} {
			runner.Registry().Watch(name, func() { ready <- struct{}{} })
		}
		for range 3 {
			<-ready
		}

		var mu sync.Mutex
		var updates []any
		res, err := caller.CallJob(ctx, "expert-a", "analyze", "doc", func(u any) {
			mu.Lock()
			updates = append(updates, u)
			mu.Unlock()
		})
		if err != nil {
			t.Fatalf("CallJob: %v", err)
		}
		if res.Payload != "A(doc)" {
			t.Fatalf("CallJob payload: got = %v, want = A(doc)", res.Payload)
		}
		mu.Lock()
		if len(updates) != 1 || updates[0] != "step-1" {
			t.Fatalf("updates: got = %v, want = [step-1]", updates)
		}
		mu.Unlock()

		group := caller.CallJobGroup(ctx, []string{"expert-a", "expert-b"}, "analyze", "x")
		if len(group) != 2 || group[0].Payload != "A(x)" || group[1].Payload != "B(x)" {
			t.Fatalf("CallJobGroup: got = %+v", group)
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("runner.Run exit: %v", err)
		}
	})
}
