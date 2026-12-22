package api

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/stablejson"
)

// This file owns OrkStack's JSON dialect. protojson writes enum values under
// their full proto name ("STATUS_SUCCEEDED"), which is noise in every API
// sample, every jq filter and every UI table: the enum's own type already says
// "status". MarshalJSON drops that prefix; UnmarshalJSON accepts both spellings
// so generated clients (which send the canonical name) and hand-written ones
// (which may send the short form) both work.
//
// The rewrite is descriptor-driven, not textual: it walks the message schema
// alongside the JSON tree and only touches values that sit in an enum-typed
// field. A user payload whose *string* value happens to be "STATUS_SUCCEEDED"
// is left untouched, and field order is preserved so output stays byte-stable
// apart from the enum values themselves.

// MarshalJSON encodes a protobuf message as JSON with enum values written
// without their type prefix: "SUCCEEDED", never "STATUS_SUCCEEDED".
func MarshalJSON(message proto.Message) ([]byte, error) {
	return MarshalJSONOptions(protojson.MarshalOptions{}, message)
}

// MarshalJSONOptions is MarshalJSON with caller-chosen protojson options.
func MarshalJSONOptions(options protojson.MarshalOptions, message proto.Message) ([]byte, error) {
	encoded, err := options.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("encode json: %w", err)
	}
	rewritten, err := rewriteEnums(encoded, message.ProtoReflect().Descriptor(), enumname.Short)
	if err != nil {
		return nil, fmt.Errorf("encode json: %w", err)
	}
	return rewritten, nil
}

// UnmarshalJSON decodes JSON into message, accepting enum values in the short
// form ("SUCCEEDED"), the proto form ("STATUS_SUCCEEDED") or lower case.
func UnmarshalJSON(data []byte, message proto.Message) error {
	return UnmarshalJSONOptions(protojson.UnmarshalOptions{}, data, message)
}

// UnmarshalJSONOptions is UnmarshalJSON with caller-chosen protojson options.
func UnmarshalJSONOptions(options protojson.UnmarshalOptions, data []byte, message proto.Message) error {
	// Text Go's decoder would alter is refused saying what is wrong with it:
	// protojson refuses it too, but half of a surrogate pair only as an
	// "unexpected EOF".
	if err := dsl.CheckJSONText(data); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	rewritten, duplicate, err := walkJSON(data, message.ProtoReflect().Descriptor(), enumname.Proto, true)
	if err != nil {
		// A reserved field or enum value is refused as itself, never through
		// protojson's diagnostics. Any other walk failure means the input is
		// not well-formed JSON the walk can read: hand the original bytes to
		// protojson for its diagnostics, but never accept a body the walk
		// could not parse.
		var refused *reservedError
		if errors.As(err, &refused) {
			return err
		}
		if protoErr := options.Unmarshal(data, message); protoErr != nil {
			return protoErr
		}
		return errors.New("invalid JSON")
	}
	if duplicate {
		// Today's rule for an object that writes a key twice is kept: the
		// enum rewrite is skipped and protojson reads the original bytes,
		// after the reserve check has inspected every occurrence.
		return options.Unmarshal(data, message)
	}
	return options.Unmarshal(rewritten, message)
}

// renameEnumValue maps one JSON enum value name to another.
type renameEnumValue func(enum protoreflect.EnumDescriptor, name string) string

// rewriteEnums re-encodes a JSON document, renaming every value that lands in
// an enum-typed field of md. Everything else, including key order, survives.
// It is the marshal path, so it runs no reserved check.
//
// Survives means unchanged in meaning: a document a decoder could read more
// than one way (a string with bytes that are not UTF-8, or with half of a
// surrogate pair, or an object that writes a key twice) is refused here, so
// the caller hands its original bytes to protojson, which refuses them too. A
// run's input or a caller's name is never silently altered by the dialect.
func rewriteEnums(data []byte, md protoreflect.MessageDescriptor, rename renameEnumValue) ([]byte, error) {
	rewritten, _, err := walkJSON(data, md, rename, false)
	return rewritten, err
}

// walkJSON parses data into the order-preserving tree and walks it once by
// descriptor. checkReserved is the decode path's reserved check: it makes the
// decoder tolerate a key written twice so every occurrence is checked, and
// reports whether one was seen so the caller can skip the enum rewrite. On
// the marshal path checkReserved is false and the decoder keeps its own
// duplicate refusal.
func walkJSON(data []byte, md protoreflect.MessageDescriptor, rename renameEnumValue, checkReserved bool) (rewritten []byte, duplicate bool, err error) {
	if err := dsl.CheckJSONText(data); err != nil {
		return nil, false, err
	}
	var decoder *jsontext.Decoder
	if checkReserved {
		decoder = jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	} else {
		decoder = jsontext.NewDecoder(bytes.NewReader(data))
	}
	node, err := decodeJSON(decoder, checkReserved, &duplicate)
	if err != nil {
		return nil, false, fmt.Errorf("decode json: %w", stablejson.Explained(err))
	}
	// The decoder reads one value and would leave whatever follows it unread;
	// the rewrite would then drop it and protojson, handed the rewrite, accept
	// "{}0" as "{}". Anything after the value is for protojson to refuse.
	if _, err := decoder.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, false, errors.New("decode json: data after the JSON value")
	}
	walker := jsonWalker{rename: rename, checkReserved: checkReserved}
	if err := walker.message(node, md); err != nil {
		return nil, false, err
	}
	if duplicate {
		return nil, true, nil
	}
	var buf bytes.Buffer
	buf.Grow(len(data))
	if err := encodeJSON(&buf, node); err != nil {
		return nil, false, err
	}
	return buf.Bytes(), false, nil
}

// jsonWalker walks one decoded JSON tree by the message descriptor, renaming
// enum values and, on the decode path, refusing reserved keys and enum values.
type jsonWalker struct {
	rename        renameEnumValue
	checkReserved bool
}

// message walks one JSON object as md. Reserved names are tested only on a
// key that resolves to no field: a declared field and a reserved name cannot
// share a spelling.
func (w *jsonWalker) message(node any, md protoreflect.MessageDescriptor) error {
	object, ok := node.(*jsonObject)
	if !ok || md == nil {
		return nil
	}
	// Well-known types (Struct, Value, Timestamp, Any, ...) have bespoke JSON
	// forms that do not mirror their fields, so walking them by descriptor
	// would misread user data.
	if strings.HasPrefix(string(md.FullName()), "google.protobuf.") {
		return nil
	}
	fields := md.Fields()
	for i := range object.fields {
		name := object.fields[i].name
		field := fields.ByJSONName(name)
		if field == nil {
			field = fields.ByTextName(name)
		}
		if field == nil {
			if w.checkReserved && md.ReservedNames().Has(protoreflect.Name(name)) {
				return newReservedFieldError(md, name)
			}
			continue
		}
		value, err := w.field(object.fields[i].value, field)
		if err != nil {
			return err
		}
		object.fields[i].value = value
	}
	return nil
}

// field walks one field's value according to its cardinality. Map keys are
// never checked; map values of message or enum type are.
func (w *jsonWalker) field(node any, field protoreflect.FieldDescriptor) (any, error) {
	switch {
	case field.IsMap():
		entries, ok := node.(*jsonObject)
		if !ok {
			return node, nil
		}
		value := field.MapValue()
		for i := range entries.fields {
			rewritten, err := w.singular(entries.fields[i].value, value)
			if err != nil {
				return nil, err
			}
			entries.fields[i].value = rewritten
		}
		return node, nil
	case field.IsList():
		items, ok := node.([]any)
		if !ok {
			return node, nil
		}
		for i := range items {
			rewritten, err := w.singular(items[i], field)
			if err != nil {
				return nil, err
			}
			items[i] = rewritten
		}
		return node, nil
	default:
		return w.singular(node, field)
	}
}

// singular rewrites one enum value or descends into one nested message.
func (w *jsonWalker) singular(node any, field protoreflect.FieldDescriptor) (any, error) {
	switch field.Kind() {
	case protoreflect.EnumKind:
		return w.enumValue(node, field)
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if err := w.message(node, field.Message()); err != nil {
			return nil, err
		}
		return node, nil
	default:
		return node, nil
	}
}

// enumValue rewrites one enum value name and, on the decode path, refuses a
// reserved enum name under any spelling Proto tries and a reserved enum
// number.
func (w *jsonWalker) enumValue(node any, field protoreflect.FieldDescriptor) (any, error) {
	enum := field.Enum()
	switch value := node.(type) {
	case string:
		rewritten := w.rename(enum, value)
		if w.checkReserved && rewritten == value && enum.Values().ByName(protoreflect.Name(value)) == nil &&
			enumname.IsReserved(enum, value) {
			return nil, newReservedEnumNameError(enum, value)
		}
		return rewritten, nil
	case stablejson.Number:
		if w.checkReserved {
			if number, ok := jsonEnumNumber(string(value)); ok && enum.ReservedRanges().Has(number) {
				return nil, newReservedEnumNumberError(enum, number)
			}
		}
		return node, nil
	default:
		return node, nil
	}
}

// ---------------------------------------------------------------------------
// Order-preserving JSON tree
// ---------------------------------------------------------------------------

// jsonObject is a JSON object that remembers the order its keys arrived in.
// encoding/json's map[string]any sorts keys on the way out, which would
// scramble protojson's field-number ordering for every message we touch.
type jsonObject struct {
	fields []jsonField
}

type jsonField struct {
	name  string
	value any
}

// jsonChunks grows a decoded array or object's fields without the repeated
// copying a plain slice's geometric growth does at the read limit. Chunks
// double from one element to jsonChunkMax, then stay that size; the final
// slice is copied once to its exact length.
const jsonChunkMax = 16 << 10

type jsonChunks[T any] struct {
	chunks [][]T
	total  int
}

func (c *jsonChunks[T]) add(value T) {
	if len(c.chunks) == 0 || len(c.chunks[len(c.chunks)-1]) == cap(c.chunks[len(c.chunks)-1]) {
		size := 1
		if len(c.chunks) > 0 {
			size = cap(c.chunks[len(c.chunks)-1]) * 2
			if size > jsonChunkMax {
				size = jsonChunkMax
			}
		}
		c.chunks = append(c.chunks, make([]T, 0, size))
	}
	last := len(c.chunks) - 1
	c.chunks[last] = append(c.chunks[last], value)
	c.total++
}

func (c *jsonChunks[T]) slice() []T {
	if c.total == 0 {
		return []T{}
	}
	if len(c.chunks) == 1 {
		return c.chunks[0]
	}
	out := make([]T, 0, c.total)
	for _, chunk := range c.chunks {
		out = append(out, chunk...)
	}
	return out
}

// decodeJSON reads one JSON value, preserving object key order and number text.
// In strict mode the decoder refuses an object that writes a key twice. In
// duplicate-tolerant mode (the decode path's reserved check) decodeJSON notes
// a duplicate seen in *duplicate, with one hash set per object that has a
// second key, and hands on every occurrence so the walk checks them all.
func decodeJSON(decoder *jsontext.Decoder, detectDuplicates bool, duplicate *bool) (any, error) {
	token, err := decoder.ReadToken()
	if err != nil {
		return nil, err
	}
	switch token.Kind() {
	case 'n':
		return nil, nil
	case 't', 'f':
		return token.Bool(), nil
	case '"':
		return token.String(), nil
	case '0':
		return stablejson.Number(token.String()), nil
	case '{':
		var fields jsonChunks[jsonField]
		var seen map[string]struct{}
		keysRead := 0
		firstKey := ""
		for decoder.PeekKind() != '}' {
			key, err := decoder.ReadToken()
			if err != nil {
				return nil, err
			}
			name := key.String() // an object's key is always a string token
			if detectDuplicates {
				if keysRead == 0 {
					firstKey = name
				} else {
					if seen == nil {
						seen = make(map[string]struct{}, 4)
						seen[firstKey] = struct{}{}
					}
					if _, ok := seen[name]; ok {
						*duplicate = true
					} else {
						seen[name] = struct{}{}
					}
				}
				keysRead++
			}
			value, err := decodeJSON(decoder, detectDuplicates, duplicate)
			if err != nil {
				return nil, err
			}
			fields.add(jsonField{name: name, value: value})
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
		return &jsonObject{fields: fields.slice()}, nil
	case '[':
		var items jsonChunks[any]
		for decoder.PeekKind() != ']' {
			item, err := decodeJSON(decoder, detectDuplicates, duplicate)
			if err != nil {
				return nil, err
			}
			items.add(item)
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
		return items.slice(), nil
	default:
		return nil, fmt.Errorf("unexpected JSON token %v", token)
	}
}

// encodeJSON writes a decoded tree back out compactly.
func encodeJSON(buf *bytes.Buffer, node any) error {
	switch value := node.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		buf.WriteString(strconv.FormatBool(value))
	case stablejson.Number:
		buf.WriteString(value.String())
	case string:
		return encodeJSONString(buf, value)
	case []any:
		buf.WriteByte('[')
		for i, item := range value {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := encodeJSON(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case *jsonObject:
		buf.WriteByte('{')
		for i, field := range value.fields {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := encodeJSONString(buf, field.name); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := encodeJSON(buf, field.value); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("encode json: unsupported value %T", node)
	}
	return nil
}

// encodeJSONString writes a quoted string without HTML escaping, matching
// protojson (encoding/json would turn "<" into "\u003c").
func encodeJSONString(buf *bytes.Buffer, value string) error {
	quoted, err := json.Marshal(value, stablejson.Unescaped)
	if err != nil {
		return fmt.Errorf("encode json: %w", err)
	}
	buf.Write(quoted)
	return nil
}
