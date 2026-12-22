package bus

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// ErrMessageComplexity is returned when a wire payload exceeds its DecodeBudget.
var ErrMessageComplexity = errors.New("message exceeds protobuf decode budget")

// DecodeBudget bounds untrusted Protobuf wire decoding against field-explosion
// and deep-nesting DoS attacks (inspired by LiveKit's pkg/utils/protobudget.go).
type DecodeBudget struct {
	MaxBytes  int
	MaxFields int
	MaxDepth  int
}

// DefaultDecodeBudget returns a safe default budget matching a 2 MiB control/media envelope.
func DefaultDecodeBudget() DecodeBudget {
	return DecodeBudget{
		MaxBytes:  2 << 20,
		MaxFields: 65536,
		MaxDepth:  32,
	}
}

// ValidateProtobufBudget walks raw Protobuf wire bytes without allocating message
// structs and verifies size, field count, and nesting depth limits.
func ValidateProtobufBudget(data []byte, budget DecodeBudget) error {
	if budget.MaxBytes <= 0 {
		budget = DefaultDecodeBudget()
	}
	if len(data) > budget.MaxBytes {
		return fmt.Errorf("%w: payload size %d > max %d", ErrMessageComplexity, len(data), budget.MaxBytes)
	}
	fields := 0
	return walkWire(data, 0, &fields, budget)
}

func walkWire(b []byte, depth int, fields *int, budget DecodeBudget) error {
	if budget.MaxDepth > 0 && depth > budget.MaxDepth {
		return fmt.Errorf("%w: nesting depth %d > max %d", ErrMessageComplexity, depth, budget.MaxDepth)
	}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		*fields++
		if budget.MaxFields > 0 && *fields > budget.MaxFields {
			return fmt.Errorf("%w: field count %d > max %d", ErrMessageComplexity, *fields, budget.MaxFields)
		}
		switch typ {
		case protowire.BytesType:
			val, vn := protowire.ConsumeBytes(b)
			if vn < 0 {
				return protowire.ParseError(vn)
			}
			b = b[vn:]
			// If val itself parses cleanly as a nested protobuf message, enforce depth budget.
			if len(val) > 0 && budget.MaxDepth > 0 && depth+1 > budget.MaxDepth {
				if _, _, tn := protowire.ConsumeTag(val); tn > 0 {
					return fmt.Errorf("%w: nesting depth %d > max %d", ErrMessageComplexity, depth+1, budget.MaxDepth)
				}
			}
		case protowire.VarintType, protowire.Fixed32Type, protowire.Fixed64Type,
			protowire.StartGroupType, protowire.EndGroupType:
			vn := protowire.ConsumeFieldValue(num, typ, b)
			if vn < 0 {
				return protowire.ParseError(vn)
			}
			b = b[vn:]
		}
	}
	return nil
}

// DecodeMessageBounded validates data against budget before decoding it via DecodeMessage.
func DecodeMessageBounded(data []byte, budget DecodeBudget) (Message, error) {
	if err := ValidateProtobufBudget(data, budget); err != nil {
		return Message{}, err
	}
	return DecodeMessage(data)
}
