package llm_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/llm"
	"github.com/greatacademy/pipego/libs/pipeline"
)

type fixedClock struct {
	played time.Duration
}

func (c fixedClock) PlayedDuration() time.Duration { return c.played }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestAssistantAggregatorWordAlignedInterruptionTruncation(t *testing.T) {
	lctx := llm.NewContext()
	// User interrupts at 350ms into playback (after word timestamps have been processed).
	aa := llm.NewAssistantAggregator(lctx, llm.WithPlayedDurationSource(fixedClock{played: 350 * time.Millisecond}))

	tsSeen := make(chan struct{}, 1)
	watch := pipeline.FuncProcessor("WatchTS", func(ctx context.Context, bp *pipeline.BaseProcessor, f frames.Frame, dir pipeline.Direction) error {
		if _, ok := f.(*frames.TTSWordTimestampsFrame); ok {
			select {
			case tsSeen <- struct{}{}:
			default:
			}
		}
		return bp.PushFrame(ctx, f, dir)
	})

	p := pipeline.New(aa, watch)
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	_ = p.QueueFrame(t.Context(), frames.NewStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewLLMFullResponseStartFrame(), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewLLMTextFrame("Hello world this unread tail should be dropped on barge in."), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewTTSWordTimestampsFrame("c1",
		frames.TTSWordTimestamp{Word: "Hello", Start: 0, End: 180 * time.Millisecond},
		frames.TTSWordTimestamp{Word: "world", Start: 200 * time.Millisecond, End: 340 * time.Millisecond},
		frames.TTSWordTimestamp{Word: "this", Start: 400 * time.Millisecond, End: 520 * time.Millisecond},
		frames.TTSWordTimestamp{Word: "unread", Start: 550 * time.Millisecond, End: 700 * time.Millisecond},
	), pipeline.Downstream)
	<-tsSeen

	_ = p.QueueFrame(t.Context(), frames.NewInterruptionFrame(), pipeline.Downstream)
	_ = p.QueueFrame(t.Context(), frames.NewEndFrame(), pipeline.Downstream)
	<-p.Done()

	msgs := lctx.Messages()
	if len(msgs) != 1 || msgs[0].Content != "Hello world" {
		t.Fatalf("expected truncated assistant context 'Hello world', got %+v", msgs)
	}
}

func TestMultimodalUserAggregatorWithImageRequest(t *testing.T) {
	lctx := llm.NewContext()
	ua := llm.NewUserAggregator(lctx)

	_, err := pipeline.RunTest(
		t.Context(),
		[]pipeline.Processor{ua},
		frames.NewInputImageRawFrame([]byte{0x89, 0x50, 0x4E, 0x47}, 64, 64, "png"),
		frames.NewUserImageRequestFrame("u1", "What is on my screen?"),
	)
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	msgs := lctx.Messages()
	if len(msgs) != 1 || len(msgs[0].Parts) != 2 || msgs[0].Parts[1].Type != "image_base64" {
		t.Fatalf("expected multimodal message with text + image_base64, got %+v", msgs)
	}
}

func TestGoalDrivenIVRNavigatorAndDynamicVAD(t *testing.T) {
	nav := llm.NewGoalIVRNavigator("reach billing department", func(_ context.Context, goal string, history []llm.Message) (string, error) {
		last := history[len(history)-1].Content
		if strings.Contains(last, "press 2 for billing") {
			return "<mode>ivr</mode><ivr>2</ivr>", nil
		}
		if strings.Contains(last, "Hi this is Sarah") {
			return "<mode>conversation</mode><ivr>completed</ivr>", nil
		}
		return "<ivr>wait</ivr>", nil
	})

	res, err := pipeline.RunTest(
		t.Context(),
		[]pipeline.Processor{nav},
		frames.NewTranscriptionFrame("Welcome, press 1 for sales or press 2 for billing.", "ivr", "en"),
		frames.NewTranscriptionFrame("Hi this is Sarah in billing, how can I help?", "ivr", "en"),
	)
	if err != nil {
		t.Fatalf("RunTest IVR: %v", err)
	}

	var gotDTMF string
	var statuses []frames.IVRStatus
	var vadStops []float64
	for _, f := range res.Downstream {
		switch v := f.(type) {
		case *frames.DTMFOutputFrame:
			gotDTMF += v.Digit
		case *frames.IVRStatusFrame:
			statuses = append(statuses, v.Status)
		case *frames.VADParamsUpdateFrame:
			if v.StopSecs != nil {
				vadStops = append(vadStops, *v.StopSecs)
			}
		}
	}
	if gotDTMF != "2" {
		t.Fatalf("expected DTMF '2', got %q", gotDTMF)
	}
	if len(statuses) != 2 || statuses[0] != frames.IVRStatusDetected || statuses[1] != frames.IVRStatusCompleted {
		t.Fatalf("unexpected IVR statuses: %v", statuses)
	}
	if len(vadStops) != 2 || vadStops[0] != 2.0 || vadStops[1] != 0.8 {
		t.Fatalf("expected VAD StopSecs [2.0, 0.8], got %v", vadStops)
	}
}

func TestStreamableHTTPAndStdioMCPClients(t *testing.T) {
	var seenSession atomic.Value
	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if sid := r.Header.Get("Mcp-Session-Id"); sid != "" {
				seenSession.Store(sid)
			}
			hdr := make(http.Header)
			hdr.Set("Mcp-Session-Id", "sess-mcp-99")
			hdr.Set("Content-Type", "text/event-stream")
			sseBody := "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"resources\":[{\"uri\":\"file:///doc.md\",\"name\":\"doc\"}]}}\n\n" +
				"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"prompts\":[{\"name\":\"greet\"}]}}\n\n"
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(bytes.NewReader([]byte(sseBody))),
			}, nil
		}),
	}

	mcp := llm.NewMCPClient(llm.MCPConfig{
		Endpoint:   "http://mcp.internal/rpc",
		HTTPClient: httpClient,
	})
	defer func() { _ = mcp.Close() }()

	resList, err := mcp.ListResources(t.Context())
	if err != nil || len(resList) != 1 || resList[0].Name != "doc" {
		t.Fatalf("ListResources over SSE failed: %v (%+v)", err, resList)
	}
	prompts, err := mcp.ListPrompts(t.Context())
	if err != nil || len(prompts) != 1 || prompts[0].Name != "greet" {
		t.Fatalf("ListPrompts over SSE failed: %v (%+v)", err, prompts)
	}
	if seenSession.Load() != "sess-mcp-99" {
		t.Fatalf("expected Mcp-Session-Id persistence, got %v", seenSession.Load())
	}

	// Stdio subprocess MCP transport using sh one-liner JSON-RPC responder.
	stdioMCP, err := llm.NewStdioMCPClient(t.Context(), llm.StdioMCPConfig{
		Command: "/bin/sh",
		Args: []string{"-c", `while IFS= read -r line; do
  echo '{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"ping_stdio","description":"ping"}]}}'
done`},
	})
	if err != nil {
		t.Fatalf("NewStdioMCPClient: %v", err)
	}
	defer func() { _ = stdioMCP.Close() }()

	tools, err := stdioMCP.ListTools(t.Context())
	if err != nil || len(tools) != 1 || tools[0].Name != "ping_stdio" {
		t.Fatalf("Stdio ListTools failed: %v (%+v)", err, tools)
	}
}
