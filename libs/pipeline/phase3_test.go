package pipeline

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
)

func TestSimulatedClockAndVideoInSampler(t *testing.T) {
	clk := NewSimulatedClock(time.Time{})
	ch1 := clk.After(100 * time.Millisecond)
	ch2 := clk.After(250 * time.Millisecond)

	clk.Advance(150 * time.Millisecond)
	select {
	case <-ch1:
	default:
		t.Fatal("expected 100ms timer to fire at 150ms")
	}
	select {
	case <-ch2:
		t.Fatal("250ms timer fired early")
	default:
	}
	clk.Advance(100 * time.Millisecond)
	select {
	case <-ch2:
	default:
		t.Fatal("expected 250ms timer to fire at 250ms")
	}

	sampler := NewVideoInSampler(2.0, clk) // 1 frame per 500ms
	ctx := context.Background()
	h, err := NewHarness(ctx, sampler)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	img := frames.NewInputImageRawFrame([]byte{1, 2, 3}, 16, 16, "rgb")
	_ = h.Push(ctx, img)
	_ = h.Push(ctx, frames.NewInputImageRawFrame([]byte{4, 5, 6}, 16, 16, "rgb")) // dropped (<500ms)
	time.Sleep(15 * time.Millisecond)
	clk.Advance(600 * time.Millisecond)
	_ = h.Push(ctx, frames.NewInputImageRawFrame([]byte{7, 8, 9}, 16, 16, "rgb")) // allowed
	time.Sleep(15 * time.Millisecond)
	sampler.CaptureNext()
	_ = h.Push(ctx, frames.NewInputImageRawFrame([]byte{10}, 16, 16, "rgb")) // forced

	time.Sleep(30 * time.Millisecond)
	var count int
	for _, f := range h.Downstream() {
		if _, ok := f.(*frames.InputImageRawFrame); ok {
			count++
		}
	}
	if count != 3 {
		t.Fatalf("expected 3 sampled images, got %d", count)
	}
}

func TestProducerConsumerAndTextTransformer(t *testing.T) {
	ctx := context.Background()
	prod := NewProducerProcessor("TapText", func(f frames.Frame) bool {
		_, ok := f.(*frames.TextFrame)
		return ok
	}, true)
	cons := NewConsumerProcessor("UpperConsumer", prod, Downstream, func(_ context.Context, f frames.Frame) ([]frames.Frame, error) {
		tf := f.(*frames.TextFrame)
		return []frames.Frame{frames.NewTTSTextFrame(strings.ToUpper(tf.Text))}, nil
	})
	xform := NewTextTransformerProcessor("Exclaim", TransformTargetTTSText, func(_ context.Context, text string) (string, error) {
		return text + "!", nil
	})

	h1, err := NewHarness(ctx, prod)
	if err != nil {
		t.Fatalf("h1: %v", err)
	}
	defer func() { _ = h1.Close() }()

	h2, err := NewHarness(ctx, cons, xform)
	if err != nil {
		t.Fatalf("h2: %v", err)
	}
	defer func() { _ = h2.Close() }()

	_ = h1.Push(ctx, frames.NewTextFrame("hello"))
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for _, f := range h2.Downstream() {
			if tts, ok := f.(*frames.TTSTextFrame); ok && tts.Text == "HELLO!" {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("consumer/transformer did not emit HELLO!, got %v", h2.Downstream())
}

func TestServiceSwitcherRequestTrackerAndDelegation(t *testing.T) {
	ctx := context.Background()
	svcA := FuncProcessor("SvcA", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if tf, ok := f.(*frames.TextFrame); ok {
			return bp.PushFrame(ctx, frames.NewTextFrame("A:"+tf.Text), dir)
		}
		return bp.PushFrame(ctx, f, dir)
	})
	svcB := FuncProcessor("SvcB", func(ctx context.Context, bp *BaseProcessor, f frames.Frame, dir Direction) error {
		if tf, ok := f.(*frames.TextFrame); ok {
			return bp.PushFrame(ctx, frames.NewTextFrame("B:"+tf.Text), dir)
		}
		return bp.PushFrame(ctx, f, dir)
	})
	tracker := NewServiceSwitcherRequestTracker(nil, nil)
	sw := NewServiceSwitcher(svcA, svcB)
	h, err := NewHarness(ctx, tracker, sw)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	_ = h.Push(ctx, frames.NewLLMFullResponseStartFrame())
	_ = h.Push(ctx, NewSwitchServiceFrame("SvcB")) // deferred while LLM response is in flight
	_ = h.Push(ctx, frames.NewTextFrame("during"))
	_ = h.Push(ctx, frames.NewLLMFullResponseEndFrame()) // flushes deferred switch to SvcB
	_ = h.Push(ctx, frames.NewTextFrame("after"))

	time.Sleep(40 * time.Millisecond)
	var seen []string
	for _, f := range h.Downstream() {
		if tf, ok := f.(*frames.TextFrame); ok {
			seen = append(seen, tf.Text)
		}
	}
	if strings.Join(seen, ",") != "A:during,B:after" {
		t.Fatalf("unexpected service switch sequence: %v", seen)
	}

	// Test PredictiveDelegation & LLMWithBackend
	pd := NewPredictiveDelegation(
		func(_ context.Context, text string) (bool, error) {
			return strings.Contains(text, "math"), nil
		},
		func(_ context.Context, _ string) (string, error) { return "fast-hi", nil },
		func(_ context.Context, _ string) (string, error) { return "deep-42", nil },
	)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	hPD, err := NewHarness(ctx, pd)
	if err != nil {
		t.Fatalf("hPD: %v", err)
	}
	defer func() { _ = hPD.Close() }()
	_ = hPD.Push(ctx, frames.NewTranscriptionFrame("solve math", "u1", "en"))
	time.Sleep(30 * time.Millisecond)
	var gotLLM string
	llmObs := NewLLMLogObserver(logger)
	txObs := NewTranscriptionLogObserver(logger, true)
	dbgObs := NewDebugLogObserver(logger, nil)
	for _, f := range hPD.Downstream() {
		ev := FrameEvent{Processor: "PD", Frame: f, Direction: Downstream}
		llmObs.OnPushFrame(ev)
		txObs.OnPushFrame(ev)
		dbgObs.OnPushFrame(ev)
		if lt, ok := f.(*frames.LLMTextFrame); ok {
			gotLLM = lt.Text
		}
	}
	if gotLLM != "deep-42" {
		t.Fatalf("expected deep-42, got %q", gotLLM)
	}
	if !strings.Contains(logBuf.String(), "deep-42") {
		t.Fatalf("expected LLMLogObserver output to include deep-42, got %s", logBuf.String())
	}
}

func TestGatedVoicemailDetectorAndSecurity(t *testing.T) {
	ctx := context.Background()
	var vmMu sync.Mutex
	var vmGreeting string
	gvd := NewGatedVoicemailDetector(nil, nil, func(ctx context.Context, bp *BaseProcessor, greeting string) error {
		vmMu.Lock()
		vmGreeting = greeting
		vmMu.Unlock()
		return bp.PushFrame(ctx, frames.NewTTSSpeakFrame("Hi, leaving a voicemail!"), Downstream)
	})
	h, err := NewHarness(ctx, gvd)
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = h.Close() }()

	_ = h.Push(ctx, frames.NewTTSSpeakFrame("Hello live human!")) // buffered and discarded on VM
	_ = h.Push(ctx, frames.NewTranscriptionFrame("Please leave a message after the tone", "callee", "en"))
	_ = h.Push(ctx, frames.NewUserStoppedSpeakingFrame())
	time.Sleep(30 * time.Millisecond)

	vmMu.Lock()
	gotG := vmGreeting
	vmMu.Unlock()
	if !strings.Contains(gotG, "leave a message") {
		t.Fatalf("expected voicemail greeting, got %q", gotG)
	}
	var speaks []string
	for _, f := range h.Downstream() {
		if sf, ok := f.(*frames.TTSSpeakFrame); ok {
			speaks = append(speaks, sf.Text)
		}
	}
	if len(speaks) != 1 || speaks[0] != "Hi, leaving a voicemail!" {
		t.Fatalf("unexpected spoken frames: %v", speaks)
	}

	// SSRF guard, redaction, and origin validator
	guard := NewSSRFGuard(false)
	guard.LookupIP = func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == "api.openai.com" {
			return []netip.Addr{netip.MustParseAddr("104.18.7.192")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
	}
	if err := guard.ValidateURL(ctx, "https://api.openai.com/v1/chat"); err != nil {
		t.Fatalf("expected public HTTPS URL allowed, got %v", err)
	}
	if err := guard.ValidateURL(ctx, "https://127.0.0.1/admin"); !errors.Is(err, ErrDisallowedURL) {
		t.Fatalf("expected loopback blocked, got %v", err)
	}
	if err := guard.ValidateURL(ctx, "https://metadata.internal/latest"); !errors.Is(err, ErrDisallowedURL) {
		t.Fatalf("expected link-local metadata blocked, got %v", err)
	}

	redacted := RedactSensitiveMap(map[string]any{
		"openai_api_key": "sk-secret",
		"header":         "Bearer eyJhbGciOiJIUzI1NiJ9",
		"model":          "gpt-4o",
	})
	if redacted["openai_api_key"] != RedactedPlaceholder || !strings.Contains(redacted["header"].(string), RedactedPlaceholder) {
		t.Fatalf("redaction failed: %#v", redacted)
	}

	ov := NewOriginValidator([]string{"https://app.example.com", "https://*.pipego.dev"}, false)
	if !ov.IsAllowed("https://app.example.com") || !ov.IsAllowed("https://studio.pipego.dev") {
		t.Fatal("expected allowed origins to pass")
	}
	if ov.IsAllowed("https://evil.com") || ov.IsAllowed("") {
		t.Fatal("expected disallowed/empty origins to fail")
	}
}
