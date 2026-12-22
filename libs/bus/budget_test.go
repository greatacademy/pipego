package bus_test

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/greatacademy/pipego/libs/bus"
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
