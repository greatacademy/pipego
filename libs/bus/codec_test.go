package bus_test

import (
	"bytes"
	"testing"

	"github.com/greatacademy/pipego/libs/bus"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestProtobufCodecRoundTrip(t *testing.T) {
	// Case 1: Job request with structured JSON payload.
	jobMsg := bus.NewMessage(bus.KindJobRequest, "planner", "researcher", map[string]any{"query": "pipego"})
	jobMsg.JobID = "job-42"
	jobMsg.JobName = "search"

	raw, err := bus.EncodeMessage(jobMsg)
	if err != nil {
		t.Fatalf("EncodeMessage job: %v", err)
	}
	gotJob, err := bus.DecodeMessage(raw)
	if err != nil {
		t.Fatalf("DecodeMessage job: %v", err)
	}
	if gotJob.Kind != bus.KindJobRequest || gotJob.Source != "planner" || gotJob.Target != "researcher" || gotJob.JobID != "job-42" || gotJob.JobName != "search" {
		t.Fatalf("decoded job mismatch: %+v", gotJob)
	}
	pm, ok := gotJob.Payload.(map[string]any)
	if !ok || pm["query"] != "pipego" {
		t.Fatalf("decoded job payload = %#v", gotJob.Payload)
	}

	// Case 2: Binary audio frame over FrameWire.
	pcm := []byte{1, 2, 3, 4, 5, 6}
	frameMsg := bus.NewMessage(bus.KindFrame, "edge", "stt", bus.FramePayload{
		Frame:     frames.NewInputAudioRawFrame(pcm, 16000, 1),
		Direction: pipeline.Downstream,
	})
	rawFrame, err := bus.EncodeMessage(frameMsg)
	if err != nil {
		t.Fatalf("EncodeMessage frame: %v", err)
	}
	gotFrameMsg, err := bus.DecodeMessage(rawFrame)
	if err != nil {
		t.Fatalf("DecodeMessage frame: %v", err)
	}
	fp, ok := gotFrameMsg.Payload.(bus.FramePayload)
	if !ok {
		t.Fatalf("expected FramePayload, got %T", gotFrameMsg.Payload)
	}
	af, ok := fp.Frame.(*frames.InputAudioRawFrame)
	if !ok {
		t.Fatalf("expected InputAudioRawFrame, got %T", fp.Frame)
	}
	if !bytes.Equal(af.Audio, pcm) || af.SampleRate != 16000 || af.NumChannels != 1 {
		t.Fatalf("decoded audio mismatch: %+v", af)
	}
}
