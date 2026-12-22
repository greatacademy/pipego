package daily

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestNativeEventDispatchAndCallbacks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var firstJoinCount, joinCount, leftCount, appMsgCount, dialoutAnswered, recStarted atomic.Int32
	var lastState string

	tr := newNativeTransportWithHandle(
		NativeConfig{
			AudioInSampleRate:  16000,
			AudioOutSampleRate: 16000,
			AudioChannels:      1,
			Callbacks: NativeCallbacks{
				OnCallStateUpdated:       func(state string) { lastState = state },
				OnFirstParticipantJoined: func(_ map[string]any) { firstJoinCount.Add(1) },
				OnParticipantJoined:      func(_ map[string]any) { joinCount.Add(1) },
				OnParticipantLeft:        func(_ map[string]any, _ string) { leftCount.Add(1) },
				OnAppMessage:             func(_ any, _ string) { appMsgCount.Add(1) },
				OnDialoutAnswered:        func(_ map[string]any) { dialoutAnswered.Add(1) },
				OnRecordingStarted:       func(_ map[string]any) { recStarted.Add(1) },
			},
		},
		true, true, false,
		nativeSymbols{}, 0, "", "", "mic-1", "",
	)

	hIn, err := pipeline.NewHarness(ctx, tr.Input())
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	defer func() { _ = hIn.Close() }()

	// Local participant does not fire OnFirstParticipantJoined.
	tr.DispatchEventJSON(ctx, []byte(`{"action":"participant-joined","participant":{"id":"local","info":{"isLocal":true}}}`))
	if firstJoinCount.Load() != 0 {
		t.Fatalf("local participant should not trigger OnFirstParticipantJoined")
	}
	// First remote participant triggers OnFirstParticipantJoined once; second does not.
	tr.DispatchEventJSON(ctx, []byte(`{"action":"participant-joined","participant":{"id":"p1","info":{"isLocal":false}}}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"participant-joined","participant":{"id":"p2","info":{"isLocal":false}}}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"participant-left","participant":{"id":"p1"},"reason":"left"}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"call-state-updated","state":"joined"}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"app-message","from":"p1","data":{"label":"rtvi-ai","type":"client-ready"}}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"transcription-message","participantId":"p1","text":"hel","rawResponse":{"is_final":false}}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"transcription-message","participantId":"p1","text":"hello world","rawResponse":{"is_final":true}}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"dtmf-event","tones":"1#"}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"dialout-answered","sessionId":"s1"}`))
	tr.DispatchEventJSON(ctx, []byte(`{"action":"recording-started","streamId":"rec1"}`))

	if firstJoinCount.Load() != 1 || joinCount.Load() != 3 || leftCount.Load() != 1 {
		t.Fatalf("unexpected participant counts: first=%d join=%d left=%d", firstJoinCount.Load(), joinCount.Load(), leftCount.Load())
	}
	if appMsgCount.Load() != 1 || dialoutAnswered.Load() != 1 || recStarted.Load() != 1 || lastState != "joined" {
		t.Fatalf("unexpected callbacks: app=%d dialout=%d rec=%d state=%q", appMsgCount.Load(), dialoutAnswered.Load(), recStarted.Load(), lastState)
	}

	var gotMsg, gotInterim, gotFinal bool
	var dtmfDigits string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		gotMsg, gotInterim, gotFinal = false, false, false
		dtmfDigits = ""
		for _, f := range hIn.Downstream() {
			switch v := f.(type) {
			case *frames.TransportMessageFrame:
				gotMsg = true
			case *frames.InterimTranscriptionFrame:
				if v.Text == "hel" && v.UserID == "p1" {
					gotInterim = true
				}
			case *frames.TranscriptionFrame:
				if v.Text == "hello world" && v.UserID == "p1" {
					gotFinal = true
				}
			case *frames.InputDTMFFrame:
				dtmfDigits += v.Digit
			}
		}
		if gotMsg && gotInterim && gotFinal && dtmfDigits == "1#" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !gotMsg || !gotInterim || !gotFinal || dtmfDigits != "1#" {
		t.Fatalf("unexpected downstream frames: msg=%v interim=%v final=%v dtmf=%q", gotMsg, gotInterim, gotFinal, dtmfDigits)
	}
}

func TestNativeDailyCoreLifecycleViaPurego(t *testing.T) {
	corePath := os.Getenv(EnvDailyCoreLibraryPath)
	if corePath == "" {
		t.Skipf("%s not set; skipping live libdaily_core integration test", EnvDailyCoreLibraryPath)
	}
	bridgeName := "libpipego_daily.so"
	if runtime.GOOS == "darwin" {
		bridgeName = "libpipego_daily.dylib"
	}
	bridgePath := filepath.Join("rust", "target", "release", bridgeName)
	if _, err := os.Stat(bridgePath); err != nil {
		t.Skipf("bridge library not built at %s (%v)", bridgePath, err)
	}

	tr, err := NewNativeTransport(NativeConfig{
		AudioInSampleRate:    16000,
		AudioOutSampleRate:   16000,
		AudioChannels:        1,
		EnableVideoOut:       true,
		BridgeLibraryPath:    bridgePath,
		DailyCoreLibraryPath: corePath,
	})
	if err != nil {
		t.Fatalf("NewNativeTransport: %v", err)
	}
	defer func() { _ = tr.Close() }()

	if state := tr.CallState(); state != CallStateInitialized {
		t.Fatalf("CallState = %s, want initialized", state)
	}
	if tr.MicrophoneTrackID() == "" || tr.CameraTrackID() == "" {
		t.Fatalf("expected non-empty custom track IDs, got mic=%q cam=%q", tr.MicrophoneTrackID(), tr.CameraTrackID())
	}
	parts, err := tr.Participants()
	if err != nil {
		t.Fatalf("Participants: %v", err)
	}
	if parts == nil {
		t.Fatal("expected non-nil participants map")
	}
	// Push 10ms of PCM16 audio into real libdaily_core custom audio source.
	if err := tr.WriteAudio(context.Background(), make([]byte, 320), 16000, 1); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
}
