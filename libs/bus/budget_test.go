package bus_test

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/greatacademy/pipego/libs/bus"
	"github.com/greatacademy/pipego/libs/frames"
	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestProtobufDecodeBudgetEnforcement(t *testing.T) {
	msg := bus.NewMessage(bus.KindJobRequest, "planner", "worker-1", map[string]any{"k": "v"})
	msg.Attempt = 1700000042
	raw, err := bus.EncodeMessage(msg)
	if err != nil {
		t.Fatalf("EncodeMessage: %v", err)
	}

	// Valid under default budget, preserving monotonic Attempt field.
	decoded, err := bus.DecodeMessageBounded(raw, bus.DefaultDecodeBudget())
	if err != nil {
		t.Fatalf("DecodeMessageBounded valid: %v", err)
	}
	if decoded.Attempt != 1700000042 {
		t.Fatalf("Attempt = %d, want 1700000042", decoded.Attempt)
	}

	// Exceeding MaxBytes rejected with ErrMessageComplexity.
	_, err = bus.DecodeMessageBounded(raw, bus.DecodeBudget{MaxBytes: 4, MaxFields: 100, MaxDepth: 8})
	if !errors.Is(err, bus.ErrMessageComplexity) {
		t.Fatalf("expected ErrMessageComplexity for MaxBytes, got %v", err)
	}

	// Exceeding MaxFields rejected.
	var manyFields []byte
	for range 20 {
		manyFields = protowire.AppendTag(manyFields, 1, protowire.VarintType)
		manyFields = protowire.AppendVarint(manyFields, 1)
	}
	err = bus.ValidateProtobufBudget(manyFields, bus.DecodeBudget{MaxBytes: 1024, MaxFields: 10, MaxDepth: 8})
	if !errors.Is(err, bus.ErrMessageComplexity) {
		t.Fatalf("expected ErrMessageComplexity for MaxFields, got %v", err)
	}
}

// Ported from livekit pkg/utils/protobudget_test.go:
// TestDecodeBudgetScalesWithSizeLimit, TestDecodeBudgetAcceptsLargeRealisticMessages,
// TestDecodeBudgetRejectsEmptyMessageAmplification, deep nesting, unknown fields, truncation.
func TestDecodeBudgetEdgeCases(t *testing.T) {
	t.Run("scales with size limit", func(t *testing.T) {
		small := bus.DecodeBudgetForSize(4 << 10)
		large := bus.DecodeBudgetForSize(1 << 20)
		if small.MaxBytes >= large.MaxBytes || small.MaxFields >= large.MaxFields {
			t.Fatalf("expected larger size limit to grant higher budget: small=%+v large=%+v", small, large)
		}
	})

	t.Run("accepts large realistic audio frame message", func(t *testing.T) {
		// 128 KiB realistic PCM audio payload should never trigger false-positive field/depth errors.
		pcm := bytes.Repeat([]byte{0x0a, 0x02, 0x08, 0x01}, 32768)
		msg := bus.NewMessage(bus.KindFrame, "mic", "stt", bus.FramePayload{
			Frame:     frames.NewInputAudioRawFrame(pcm, 16000, 1),
			Direction: pipeline.Downstream,
		})
		raw, err := bus.EncodeMessage(msg)
		if err != nil {
			t.Fatalf("EncodeMessage audio: %v", err)
		}
		decoded, err := bus.DecodeMessageBounded(raw, bus.DefaultDecodeBudget())
		if err != nil {
			t.Fatalf("DecodeMessageBounded large audio rejected: %v", err)
		}
		fp, ok := decoded.Payload.(bus.FramePayload)
		if !ok {
			t.Fatalf("expected FramePayload, got %T", decoded.Payload)
		}
		af, ok := fp.Frame.(*frames.InputAudioRawFrame)
		if !ok || len(af.Audio) != len(pcm) {
			t.Fatalf("decoded audio frame mismatch: %T len=%d", fp.Frame, len(pcm))
		}
	})

	t.Run("rejects empty message amplification", func(t *testing.T) {
		// Repeated empty length-delimited submessages (2 bytes each) amplify allocations.
		var bomb []byte
		for range 500 {
			bomb = protowire.AppendTag(bomb, 9, protowire.BytesType)
			bomb = protowire.AppendBytes(bomb, nil)
		}
		err := bus.ValidateProtobufBudget(bomb, bus.DecodeBudget{MaxBytes: 64 << 10, MaxFields: 100, MaxDepth: 16})
		if !errors.Is(err, bus.ErrMessageComplexity) {
			t.Fatalf("expected ErrMessageComplexity for empty-message amplification, got %v", err)
		}
	})

	t.Run("rejects deep nesting beyond MaxDepth", func(t *testing.T) {
		// Build a 12-level nested protobuf message inside field 1.
		nested := protowire.AppendTag(nil, 1, protowire.VarintType)
		nested = protowire.AppendVarint(nested, 42)
		for range 12 {
			var outer []byte
			outer = protowire.AppendTag(outer, 1, protowire.BytesType)
			outer = protowire.AppendBytes(outer, nested)
			nested = outer
		}
		err := bus.ValidateProtobufBudget(nested, bus.DecodeBudget{MaxBytes: 4096, MaxFields: 1000, MaxDepth: 6})
		if !errors.Is(err, bus.ErrMessageComplexity) {
			t.Fatalf("expected ErrMessageComplexity for deep nesting, got %v", err)
		}
		// Same payload succeeds when MaxDepth >= 13.
		if err := bus.ValidateProtobufBudget(nested, bus.DecodeBudget{MaxBytes: 4096, MaxFields: 1000, MaxDepth: 16}); err != nil {
			t.Fatalf("expected deep nesting within MaxDepth=16 to pass, got %v", err)
		}
	})

	t.Run("accepts forward-compatible unknown fields and rejects truncated wire", func(t *testing.T) {
		msg := bus.NewMessage(bus.KindWorkerReady, "w1", "", nil)
		raw, err := bus.EncodeMessage(msg)
		if err != nil {
			t.Fatalf("EncodeMessage: %v", err)
		}
		// Append an unknown field #99 (future schema compatibility).
		withUnknown := protowire.AppendTag(raw, 99, protowire.BytesType)
		withUnknown = protowire.AppendString(withUnknown, "future-metadata")
		decoded, err := bus.DecodeMessageBounded(withUnknown, bus.DefaultDecodeBudget())
		if err != nil || decoded.Source != "w1" {
			t.Fatalf("unknown field should decode cleanly: decoded=%+v err=%v", decoded, err)
		}

		// Truncated length-delimited bytes must fail with parse error (not panic).
		truncated := protowire.AppendTag(nil, 4, protowire.BytesType)
		truncated = protowire.AppendVarint(truncated, 50) // declares 50 bytes, supplies 2
		truncated = append(truncated, 'a', 'b')
		if err := bus.ValidateProtobufBudget(truncated, bus.DefaultDecodeBudget()); err == nil {
			t.Fatalf("expected parse error for truncated wire payload")
		}
	})
}
