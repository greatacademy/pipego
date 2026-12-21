// Command multi-worker demonstrates cooperating PipeGo workers exchanging
// streaming Job RPC calls and fan-out JobGroups over a shared WorkerBus.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/greatacademy/pipego/libs/worker"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reception := worker.NewBaseWorker("reception")
	billing := worker.NewBaseWorker("billing-expert")
	support := worker.NewBaseWorker("support-expert")

	billing.RegisterJob("consult", func(jctx context.Context, jc *worker.JobContext, payload any) (any, error) {
		_ = jc.Emit(jctx, "checking invoice status...")
		return fmt.Sprintf("billing verified: %v", payload), nil
	})
	support.RegisterJob("consult", func(_ context.Context, _ *worker.JobContext, payload any) (any, error) {
		return fmt.Sprintf("support checked: %v", payload), nil
	})

	runner := worker.NewRunner(worker.WithAutoEnd(false))
	runner.AddWorkers(reception, billing, support)

	go func() {
		ready := make(chan struct{}, 2)
		runner.Registry().Watch("billing-expert", func() { ready <- struct{}{} })
		runner.Registry().Watch("support-expert", func() { ready <- struct{}{} })
		<-ready
		<-ready

		results := reception.CallJobGroup(ctx, []string{"billing-expert", "support-expert"}, "consult", "order-42")
		for _, r := range results {
			slog.Info("expert reply", "worker", r.Worker, "payload", r.Payload, "err", r.Err)
		}
		cancel()
	}()

	if err := runner.Run(ctx); err != nil {
		slog.Error("runner failed", "error", err)
		os.Exit(1)
	}
}
