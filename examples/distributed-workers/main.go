// Example distributed-workers demonstrates Pipecat's parallel-debate and
// distributed-handoff multi-worker patterns combined with LiveKit-inspired
// monotonic JobAttempt fencing, HMAC job tokens, load-aware worker selection,
// and bounded Protobuf bus serialization.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/greatacademy/pipego/libs/bus"
	"github.com/greatacademy/pipego/libs/worker"
)

type debateSummary struct {
	SelectedWorker string
	Perspectives   map[string]string
	Attempt        int64
}

func runParallelDebateAndFencedDispatch(ctx context.Context) (debateSummary, error) {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	wb := bus.NewAsyncQueueBus()
	runner := worker.NewRunner(worker.WithBus(wb), worker.WithAutoEnd(false))

	// 1. Two specialist debater workers + one coordinator.
	pro := worker.NewBaseWorker("debater-pro")
	con := worker.NewBaseWorker("debater-con")
	coord := worker.NewBaseWorker("coordinator")

	fence := worker.NewAttemptFence()
	issuer, err := worker.NewJobTokenIssuer([]byte("cluster-signing-key"))
	if err != nil {
		return debateSummary{}, err
	}

	registerDebater := func(w *worker.BaseWorker, stance string) {
		w.RegisterJob("argue", func(_ context.Context, _ *worker.JobContext, payload any) (any, error) {
			req, _ := payload.(map[string]any)
			tok, _ := req["token"].(string)
			claims, err := issuer.Verify(tok, time.Now())
			if err != nil {
				return nil, fmt.Errorf("unauthorized job: %w", err)
			}
			if !fence.Accept(claims.JobID+":"+w.Name(), claims.Attempt) {
				return nil, fmt.Errorf("stale attempt %d rejected", claims.Attempt)
			}
			return fmt.Sprintf("%s perspective on %v", stance, req["topic"]), nil
		})
	}
	registerDebater(pro, "PRO")
	registerDebater(con, "CON")

	runner.AddWorkers(pro, con, coord)
	ready := make(chan struct{}, 3)
	for _, name := range []string{"debater-pro", "debater-con", "coordinator"} {
		runner.Registry().Watch(name, func() { ready <- struct{}{} })
	}

	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	defer func() {
		cancel()
		<-runDone
	}()

	// Wait until debaters and coordinator are registered and ready.
	for range 3 {
		select {
		case <-ready:
		case <-ctx.Done():
			return debateSummary{}, ctx.Err()
		}
	}

	// 2. Select least-loaded healthy replica via SystemLoadSelector pattern.
	best, err := worker.SelectLeastLoadedWorker([]worker.WorkerNodeStatus{
		{Name: "replica-a", Load: 0.91, Connected: true},
		{Name: "replica-b", Load: 0.15, Connected: true, Draining: true},
		{Name: "replica-c", Load: 0.32, Connected: true},
	}, 0.85)
	if err != nil {
		return debateSummary{}, err
	}

	// 3. Issue scoped token + monotonic attempt and verify bounded Protobuf wire round-trip.
	attempt := worker.AdvanceAttempt(0, time.Now().UnixMilli())
	tok, err := issuer.Issue(worker.JobTokenClaims{
		JobID:      "debate-42",
		Attempt:    attempt,
		WorkerName: best.Name,
		ExpiresAt:  time.Now().Add(time.Minute).Unix(),
	})
	if err != nil {
		return debateSummary{}, err
	}

	env := bus.NewMessage(bus.KindJobRequest, "coordinator", best.Name, map[string]any{"topic": "Go vs Python"})
	env.Attempt = attempt
	wire, err := bus.EncodeMessage(env)
	if err != nil {
		return debateSummary{}, err
	}
	if _, err := bus.DecodeMessageBounded(wire, bus.DefaultDecodeBudget()); err != nil {
		return debateSummary{}, err
	}

	// 4. Fan-out parallel debate via CallJobGroup.
	results := coord.CallJobGroup(ctx, []string{"debater-pro", "debater-con"}, "argue", map[string]any{
		"topic": "Go + Rust voice pipelines",
		"token": tok,
	})
	perspectives := make(map[string]string, len(results))
	for _, r := range results {
		if r.Err != nil {
			return debateSummary{}, r.Err
		}
		perspectives[r.Worker] = fmt.Sprint(r.Payload)
	}

	return debateSummary{
		SelectedWorker: best.Name,
		Perspectives:   perspectives,
		Attempt:        attempt,
	}, nil
}

func main() {
	summary, err := runParallelDebateAndFencedDispatch(context.Background())
	if err != nil {
		slog.Error("distributed-workers failed", "error", err)
		return
	}
	slog.Info("parallel debate completed",
		"selected_worker", summary.SelectedWorker,
		"attempt", summary.Attempt,
		"perspectives", summary.Perspectives,
	)
}
