package api

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Connect's binary codec name.
const codecNameProto = "proto"

// protoCodec replaces Connect's built-in proto codec so a binary request is
// refused when it carries a field number or enum number the server's own
// descriptor reserves. The walk uses an empty type registry, so a
// google.protobuf.Any's payload is never expanded or inspected.
type protoCodec struct {
	refusals RequestRefusedCounter
}

var (
	_ connect.Codec = protoCodec{}
)

func (c protoCodec) Name() string { return codecNameProto }

func (c protoCodec) Marshal(message any) ([]byte, error) {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("marshal: %T does not implement proto.Message", message)
	}
	return proto.Marshal(protoMessage)
}

func (c protoCodec) MarshalAppend(dst []byte, message any) ([]byte, error) {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("marshal: %T does not implement proto.Message", message)
	}
	return proto.MarshalOptions{}.MarshalAppend(dst, protoMessage)
}

func (c protoCodec) MarshalStable(message any) ([]byte, error) {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("marshal: %T does not implement proto.Message", message)
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(protoMessage)
}

func (c protoCodec) IsBinary() bool { return true }

func (c protoCodec) Unmarshal(data []byte, message any) error {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("unmarshal: %T does not implement proto.Message", message)
	}
	if err := proto.Unmarshal(data, protoMessage); err != nil {
		return fmt.Errorf("unmarshal into %T: %w", message, err)
	}
	if err := checkReservedBinary(protoMessage); err != nil {
		return c.refusedOrError(protoMessage, err)
	}
	// proto.Unmarshal keeps only the last value of a duplicated singular
	// field (and clears a oneof's earlier member). Scan the raw wire so an
	// earlier reserved enum value is refused even when a later occurrence
	// overwrote or cleared it.
	if err := checkReservedBinaryWire(data, protoMessage.ProtoReflect().Descriptor()); err != nil {
		return c.refusedOrError(protoMessage, err)
	}
	return nil
}

func (c protoCodec) refusedOrError(protoMessage proto.Message, err error) error {
	var refused *reservedError
	if errors.As(err, &refused) {
		countRequestRefusedReserved(c.refusals, protoMessage)
	}
	return err
}

// checkReservedBinary walks the message's set fields and unknown bytes. An
// unknown field number in its message's reserved ranges, or an enum value in
// its enum's reserved ranges, is refused.
func checkReservedBinary(message proto.Message) error {
	options := protorange.Options{Resolver: &protoregistry.Types{}}
	return options.Range(message.ProtoReflect(), func(path protopath.Values) error {
		last := path.Index(-1)
		switch last.Step.Kind() {
		case protopath.UnknownAccessStep:
			container := path.Index(-2).Value
			if !container.IsValid() {
				return nil
			}
			md := container.Message().Descriptor()
			numbers, more := reservedUnknownFields(last.Value.Bytes(), md.ReservedRanges())
			if len(numbers) > 0 {
				return newReservedBinaryFieldsError(md, numbers, more)
			}
		case protopath.FieldAccessStep:
			fd := last.Step.FieldDescriptor()
			if fd == nil || fd.IsList() || fd.IsMap() {
				return nil
			}
			return checkReservedEnumNumber(fd.Enum(), last.Value)
		case protopath.ListIndexStep:
			fd := path.Index(-2).Step.FieldDescriptor()
			if fd == nil || !fd.IsList() || fd.Kind() != protoreflect.EnumKind {
				return nil
			}
			return checkReservedEnumNumber(fd.Enum(), last.Value)
		case protopath.MapIndexStep:
			fd := path.Index(-2).Step.FieldDescriptor()
			if fd == nil || !fd.IsMap() || fd.MapValue().Kind() != protoreflect.EnumKind {
				return nil
			}
			return checkReservedEnumNumber(fd.MapValue().Enum(), last.Value)
		}
		return nil
	}, nil)
}

func checkReservedEnumNumber(enum protoreflect.EnumDescriptor, value protoreflect.Value) error {
	if enum == nil || enum.ReservedRanges().Len() == 0 {
		return nil
	}
	number := protoreflect.EnumNumber(value.Enum())
	if enum.ReservedRanges().Has(number) {
		return newReservedEnumNumberError(enum, number)
	}
	return nil
}

// checkReservedBinaryWire scans the raw request wire by descriptor, before
// duplicate occurrences can be lost. Every occurrence of a known enum field
// is checked, singular, oneof, repeated (packed or unpacked), nested and map
// entry alike; an unknown field whose number the message reserves is refused
// with the same capped list as checkReservedBinary. google.protobuf.* message
// payloads are opaque, so Any is never expanded.
func checkReservedBinaryWire(data []byte, md protoreflect.MessageDescriptor) error {
	if md == nil || len(data) == 0 || strings.HasPrefix(string(md.FullName()), "google.protobuf.") {
		return nil
	}
	fields := md.Fields()
	var found []protoreflect.FieldNumber
	var beyond map[protoreflect.FieldNumber]struct{}
	more := 0
	addUnknown := func(number protoreflect.FieldNumber) {
		if slices.Contains(found, number) {
			return
		}
		if len(found) < reservedNumberListLimit {
			found = append(found, number)
			return
		}
		if beyond == nil {
			beyond = make(map[protoreflect.FieldNumber]struct{}, reservedNumberListLimit+4)
			for _, n := range found {
				beyond[n] = struct{}{}
			}
		}
		if _, duplicate := beyond[number]; duplicate {
			return
		}
		beyond[number] = struct{}{}
		more++
	}
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil
		}
		data = data[n:]
		fd := fields.ByNumber(number)
		switch typ {
		case protowire.VarintType:
			value, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return nil
			}
			if fd == nil {
				if md.ReservedRanges().Has(number) {
					addUnknown(number)
				}
			} else if fd.Kind() == protoreflect.EnumKind {
				if err := checkRawReservedEnum(fd.Enum(), value); err != nil {
					return err
				}
			}
			data = data[m:]
		case protowire.BytesType:
			value, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return nil
			}
			if fd == nil {
				if md.ReservedRanges().Has(number) {
					addUnknown(number)
				}
			} else if fd.IsList() && fd.Kind() == protoreflect.EnumKind {
				packed := value
				for len(packed) > 0 {
					raw, pn := protowire.ConsumeVarint(packed)
					if pn < 0 {
						break
					}
					if err := checkRawReservedEnum(fd.Enum(), raw); err != nil {
						return err
					}
					packed = packed[pn:]
				}
			} else if fd.Message() != nil {
				if err := checkReservedBinaryWire(value, fd.Message()); err != nil {
					return err
				}
			}
			data = data[m:]
		case protowire.Fixed32Type:
			_, m := protowire.ConsumeFixed32(data)
			if m < 0 {
				return nil
			}
			data = data[m:]
		case protowire.Fixed64Type:
			_, m := protowire.ConsumeFixed64(data)
			if m < 0 {
				return nil
			}
			data = data[m:]
		case protowire.StartGroupType:
			if fd == nil && md.ReservedRanges().Has(number) {
				addUnknown(number)
			}
			group, m := protowire.ConsumeGroup(number, data)
			if m < 0 {
				return nil
			}
			if fd != nil && fd.Message() != nil {
				if err := checkReservedBinaryWire(group, fd.Message()); err != nil {
					return err
				}
			}
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(number, typ, data)
			if m < 0 {
				return nil
			}
			data = data[m:]
		}
	}
	if len(found) > 0 {
		return newReservedBinaryFieldsError(md, found, more)
	}
	return nil
}

func checkRawReservedEnum(enum protoreflect.EnumDescriptor, raw uint64) error {
	if enum == nil || enum.ReservedRanges().Len() == 0 {
		return nil
	}
	number := protoreflect.EnumNumber(int32(raw))
	if enum.ReservedRanges().Has(number) {
		return newReservedEnumNumberError(enum, number)
	}
	return nil
}

// reservedUnknownFields reads an unknown field block with protowire and
// returns, in encounter order, at most reservedNumberListLimit distinct field
// numbers that the message reserves, plus how many distinct numbers past the
// limit there were.
func reservedUnknownFields(block []byte, reserved protoreflect.FieldRanges) ([]protoreflect.FieldNumber, int) {
	if reserved.Len() == 0 {
		return nil, 0
	}
	var found []protoreflect.FieldNumber
	var beyond map[protoreflect.FieldNumber]struct{}
	more := 0
	add := func(number protoreflect.FieldNumber) {
		if slices.Contains(found, number) {
			return
		}
		if len(found) < reservedNumberListLimit {
			found = append(found, number)
			return
		}
		if beyond == nil {
			beyond = make(map[protoreflect.FieldNumber]struct{}, reservedNumberListLimit+4)
			for _, n := range found {
				beyond[n] = struct{}{}
			}
		}
		if _, duplicate := beyond[number]; duplicate {
			return
		}
		beyond[number] = struct{}{}
		more++
	}
	for len(block) > 0 {
		number, typ, n := protowire.ConsumeTag(block)
		if n < 0 {
			break
		}
		block = block[n:]
		if reserved.Has(number) {
			add(number)
		}
		valueLen := protowire.ConsumeFieldValue(number, typ, block)
		if valueLen < 0 {
			break
		}
		block = block[valueLen:]
	}
	return found, more
}
