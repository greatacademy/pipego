package worker_test

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/worker"
)

func TestAttemptFenceJobTokensAndLoadSelection(t *testing.T) {
	// 1. Monotonic JobAttempt fencing across clock skew.
	a1 := worker.AdvanceAttempt(100, 95) // lagged clock still advances past prev
	if a1 != 101 {
		t.Fatalf("AdvanceAttempt(100, 95) = %d, want 101", a1)
	}
	formatted := worker.FormatJobAttempt("job-7", a1)
	jid, parsed, ok := worker.ParseJobAttempt(formatted)
	if !ok || jid != "job-7" || parsed != 101 {
		t.Fatalf("ParseJobAttempt(%q) = (%q, %d, %v)", formatted, jid, parsed, ok)
	}
	fence := worker.NewAttemptFence()
	if !fence.Accept("job-7", 101) {
		t.Fatalf("attempt 101 should be accepted")
	}
	if fence.Accept("job-7", 100) || fence.Accept("job-7", 101) {
		t.Fatalf("stale/duplicate attempts should be rejected")
	}
	if !fence.Accept("job-7", 102) {
		t.Fatalf("newer attempt 102 should be accepted")
	}

	// 2. Scoped HMAC-SHA256 job tokens.
	issuer, err := worker.NewJobTokenIssuer([]byte("super-secret-key"))
	if err != nil {
		t.Fatalf("NewJobTokenIssuer: %v", err)
	}
	now := time.Unix(2000, 0)
	tok, err := issuer.Issue(worker.JobTokenClaims{
		JobID:      "job-7",
		Attempt:    102,
		WorkerName: "voice-worker-1",
		ExpiresAt:  now.Add(60 * time.Second).Unix(),
	})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	claims, err := issuer.Verify(tok, now.Add(10*time.Second))
	if err != nil || claims.JobID != "job-7" || claims.Attempt != 102 {
		t.Fatalf("Verify valid token: claims=%+v err=%v", claims, err)
	}
	if _, err := issuer.Verify(tok, now.Add(120*time.Second)); err == nil {
		t.Fatalf("expected expired token error")
	}

	// 3. WorkerHealth grace period, load smoothing, draining, and SystemLoadSelector.
	h := worker.NewWorkerHealth(30*time.Second, 0.7)
	h.RecordLoad(0.2)
	h.RecordLoad(0.4)
	if !h.AcceptingJobs(now) {
		t.Fatalf("expected healthy worker below load threshold to accept jobs")
	}
	h.MarkDisconnected(now)
	if !h.IsHealthy(now.Add(15 * time.Second)) {
		t.Fatalf("expected healthy within 30s grace period")
	}
	if h.IsHealthy(now.Add(45 * time.Second)) {
		t.Fatalf("expected unhealthy after 30s grace period")
	}
	h.MarkConnected()
	h.StartDraining()
	if h.AcceptingJobs(now.Add(50 * time.Second)) {
		t.Fatalf("draining worker must not accept new jobs")
	}

	selected, err := worker.SelectLeastLoadedWorker([]worker.WorkerNodeStatus{
		{Name: "w-overloaded", Load: 0.92, Connected: true},
		{Name: "w-draining", Load: 0.10, Connected: true, Draining: true},
		{Name: "w-busy", Load: 0.65, Connected: true},
		{Name: "w-best", Load: 0.25, Connected: true},
	}, 0.85)
	if err != nil || selected.Name != "w-best" {
		t.Fatalf("SelectLeastLoadedWorker = %+v (err=%v), want w-best", selected, err)
	}
}

// Ported edge cases from livekit pkg/agent/jobtoken_test.go, pkg/agent/worker_test.go,
// and pkg/routing/selector/sysload_test.go.
func TestDispatchEdgeCases(t *testing.T) {
	t.Run("ParseJobAttempt malformed inputs and concurrent AttemptFence", func(t *testing.T) {
		for _, bad := range []string{"", "no-separator", ":123", "job:notanumber", "job:"} {
			if _, _, ok := worker.ParseJobAttempt(bad); ok {
				t.Fatalf("ParseJobAttempt(%q) unexpectedly succeeded", bad)
			}
		}
		// Job IDs containing ':' parse from the last ':'.
		jid, att, ok := worker.ParseJobAttempt("tenant:job-9:555")
		if !ok || jid != "tenant:job-9" || att != 555 {
			t.Fatalf("ParseJobAttempt with ':' in ID = (%q, %d, %v)", jid, att, ok)
		}

		// Concurrent attempts for the same attempt number: exactly one caller wins.
		fence := worker.NewAttemptFence()
		var accepted atomic.Int32
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				if fence.Accept("job-race", 42) {
					accepted.Add(1)
				}
			})
		}
		wg.Wait()
		if accepted.Load() != 1 {
			t.Fatalf("expected exactly 1 winner for identical attempt 42, got %d", accepted.Load())
		}
	})

	t.Run("JobTokenIssuer security boundaries", func(t *testing.T) {
		if _, err := worker.NewJobTokenIssuer(nil); err == nil {
			t.Fatalf("expected error on empty secret")
		}
		issuerA, _ := worker.NewJobTokenIssuer([]byte("secret-a"))
		issuerB, _ := worker.NewJobTokenIssuer([]byte("secret-b"))
		now := time.Unix(5000, 0)

		tok, err := issuerA.Issue(worker.JobTokenClaims{
			JobID:      "j1",
			Attempt:    1,
			WorkerName: "w1",
			ExpiresAt:  now.Add(time.Minute).Unix(),
		})
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		// Wrong secret rejected.
		if _, err := issuerB.Verify(tok, now); err == nil {
			t.Fatalf("expected verification failure with wrong secret")
		}
		// Tampered payload rejected.
		parts := strings.Split(tok, ".")
		tampered := parts[0] + "A." + parts[1]
		if _, err := issuerA.Verify(tampered, now); err == nil {
			t.Fatalf("expected tampered token rejection")
		}
		// Malformed formats rejected.
		for _, bad := range []string{"", "onlyonepart", "a.b.c", "!!!.!!!"} {
			if _, err := issuerA.Verify(bad, now); err == nil {
				t.Fatalf("expected malformed token %q rejection", bad)
			}
		}
	})

	t.Run("MovingAverage window eviction and WorkerHealth overload + reconnect", func(t *testing.T) {
		ma := worker.NewMovingAverage(3)
		ma.AddSample(1.0)
		ma.AddSample(1.0)
		ma.AddSample(1.0)
		// Sliding in 3 zeros must evict all earlier 1.0 samples.
		ma.AddSample(0.0)
		ma.AddSample(0.0)
		if avg := ma.AddSample(0.0); avg != 0.0 {
			t.Fatalf("MovingAverage after window rollover = %v, want 0", avg)
		}

		now := time.Unix(10000, 0)
		h := worker.NewWorkerHealth(30*time.Second, 0.7)
		for range 5 {
			h.RecordLoad(0.9)
		}
		if h.AcceptingJobs(now) {
			t.Fatalf("overloaded worker (0.9 >= 0.7) must not accept jobs")
		}
		// Brief disconnect then reconnect before grace expires resets disconnect clock.
		h.MarkDisconnected(now)
		h.MarkConnected()
		if !h.IsHealthy(now.Add(5 * time.Minute)) {
			t.Fatalf("reconnected worker must stay healthy")
		}
		// Repeated MarkDisconnected preserves original disconnect timestamp.
		h.MarkDisconnected(now)
		h.MarkDisconnected(now.Add(25 * time.Second))
		if h.IsHealthy(now.Add(35 * time.Second)) {
			t.Fatalf("second MarkDisconnected must not extend original grace deadline")
		}
	})

	t.Run("SelectLeastLoadedWorker rejects when all nodes ineligible", func(t *testing.T) {
		if _, err := worker.SelectLeastLoadedWorker(nil, 0.85); err == nil {
			t.Fatalf("expected error on empty node list")
		}
		_, err := worker.SelectLeastLoadedWorker([]worker.WorkerNodeStatus{
			{Name: "w-disc", Load: 0.05, Connected: false},
			{Name: "w-drain", Load: 0.05, Connected: true, Draining: true},
			{Name: "w-exact-limit", Load: 0.85, Connected: true},
		}, 0.85)
		if err == nil {
			t.Fatalf("expected error when no node is strictly below load limit")
		}
	})
}
