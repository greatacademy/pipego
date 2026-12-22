package bus

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"

	busv1 "github.com/greatacademy/pipego/libs/proto/gen/go/pipego/bus/v1"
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
	return DecodeBudgetForSize(2 << 20)
}

// DecodeBudgetForSize returns a DecodeBudget whose field limit scales linearly
// with sizeLimit (matching LiveKit's DecodeBudget scaling).
func DecodeBudgetForSize(sizeLimit int) DecodeBudget {
	if sizeLimit <= 0 {
		sizeLimit = 2 << 20
	}
	maxFields := max(sizeLimit/32, 64)
	return DecodeBudget{
		MaxBytes:  sizeLimit,
		MaxFields: maxFields,
		MaxDepth:  32,
	}
}

// ValidateProtobufBudget walks raw Protobuf wire bytes without allocating message
// structs and verifies size, field count, and nesting depth limits.
func ValidateProtobufBudget(data []byte, budget DecodeBudget) error {
	return ValidateProtoDescriptor(data, nil, budget)
}

// ValidateProtoDescriptor walks Protobuf wire bytes using optional schema metadata
// from desc so nested MessageKind fields are traversed accurately while raw
// BytesKind/StringKind fields (such as PCM audio frames) never cause false positives.
func ValidateProtoDescriptor(data []byte, desc protoreflect.MessageDescriptor, budget DecodeBudget) error {
	if budget.MaxBytes <= 0 {
		budget = DefaultDecodeBudget()
	}
	if len(data) > budget.MaxBytes {
		return fmt.Errorf("%w: payload size %d > max %d", ErrMessageComplexity, len(data), budget.MaxBytes)
	}
	fields := 0
	return walkWire(data, desc, 0, &fields, budget)
}

func walkWire(b []byte, desc protoreflect.MessageDescriptor, depth int, fields *int, budget DecodeBudget) error {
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
			if len(val) == 0 {
				continue
			}
			if desc != nil {
				fd := desc.Fields().ByNumber(num)
				if fd != nil && fd.Kind() == protoreflect.MessageKind {
					if err := walkWire(val, fd.Message(), depth+1, fields, budget); err != nil {
						return err
					}
				}
			} else if len(val) >= 2 {
				// Schema-less mode: speculatively recurse into length-delimited values
				// that parse cleanly as nested protobuf messages so deep nesting and
				// nested amplification attacks are caught without false positives on raw bytes.
				subFields := *fields
				err := walkWire(val, nil, depth+1, &subFields, budget)
				if errors.Is(err, ErrMessageComplexity) {
					return err
				}
				if err == nil {
					*fields = subFields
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

// DecodeMessageBounded validates data against budget using the BusEnvelope
// protobuf descriptor before decoding it via DecodeMessage.
func DecodeMessageBounded(data []byte, budget DecodeBudget) (Message, error) {
	var env busv1.BusEnvelope
	if err := ValidateProtoDescriptor(data, env.ProtoReflect().Descriptor(), budget); err != nil {
		return Message{}, err
	}
	return DecodeMessage(data)
}
