package worker_test

import (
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
