package api

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"strings"
	"testing"
	"unicode"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/enumname"
)

// fuzzReservedMessage is one message shape the fuzz target decodes into.
type fuzzReservedMessage struct {
	md         protoreflect.MessageDescriptor
	newMessage func() proto.Message
}

func isReservedError(err error) (*reservedError, bool) {
	var refused *reservedError
	if errors.As(err, &refused) {
		return refused, true
	}
	return nil, false
}

// checkRefusalText holds a reserved refusal to the text promises: bounded,
// no C0 or C1 control rune, and unable to begin a rendered line.
func checkRefusalText(t *testing.T, err error) {
	t.Helper()
	refused, ok := isReservedError(err)
	if !ok {
		return
	}
	text := refused.Error()
	if len(text) > 4096 {
		t.Fatalf("refusal text is %d bytes: %q", len(text), text)
	}
	if strings.Contains(text, "invalid JSON") {
		t.Fatalf("reserved refusal reported invalid JSON: %q", text)
	}
	for _, r := range text {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) || unicode.IsControl(r) {
			t.Fatalf("refusal text holds control rune %U: %q", r, text)
		}
	}
	if strings.ContainsAny(text, "\r\n") || !strings.HasPrefix(text, "the ") {
		t.Fatalf("refusal text can begin a rendered line: %q", text)
	}
}

// oracleJSONField is one object member. The oracle keeps members in order and
// does not collapse duplicate keys, so every occurrence is checked as the
// codec's tolerant walk checks it.
type oracleJSONField struct {
	name  string
	value any
}

type oracleJSONObject []oracleJSONField
type oracleJSONArray []any
type oracleJSONNumber string

// parseOracleJSON parses one JSON value into the order-preserving oracle tree.
// Duplicate object names are retained rather than overwritten.
func parseOracleJSON(data []byte) (any, bool) {
	decoder := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	value, err := parseOracleJSONValue(decoder)
	if err != nil {
		return nil, false
	}
	if _, err := decoder.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return value, true
}

func parseOracleJSONValue(decoder *jsontext.Decoder) (any, error) {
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
		return oracleJSONNumber(token.String()), nil
	case '{':
		object := oracleJSONObject{}
		for decoder.PeekKind() != '}' {
			key, err := decoder.ReadToken()
			if err != nil {
				return nil, err
			}
			name := key.String()
			value, err := parseOracleJSONValue(decoder)
			if err != nil {
				return nil, err
			}
			object = append(object, oracleJSONField{name: name, value: value})
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
		return object, nil
	case '[':
		items := oracleJSONArray{}
		for decoder.PeekKind() != ']' {
			item, err := parseOracleJSONValue(decoder)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
		return items, nil
	default:
		return nil, errors.New("unexpected JSON token")
	}
}

// oracleJSONReserved walks a decoded JSON tree independently of the production
// walk and reports whether a reserved name, enum name spelling or reserved
// number occurs where the walk reaches. Every occurrence of a duplicated key
// is visited. google.protobuf.* is never walked.
func oracleJSONReserved(md protoreflect.MessageDescriptor, node any) bool {
	if md == nil || strings.HasPrefix(string(md.FullName()), "google.protobuf.") {
		return false
	}
	object, ok := node.(oracleJSONObject)
	if !ok {
		return false
	}
	fields := md.Fields()
	for _, member := range object {
		fd := fields.ByJSONName(member.name)
		if fd == nil {
			fd = fields.ByTextName(member.name)
		}
		if fd == nil {
			if md.ReservedNames().Has(protoreflect.Name(member.name)) {
				return true
			}
			continue
		}
		if oracleJSONReservedField(fd, member.value) {
			return true
		}
	}
	return false
}

func oracleJSONReservedField(fd protoreflect.FieldDescriptor, node any) bool {
	if fd.IsMap() {
		entries, ok := node.(oracleJSONObject)
		if !ok {
			return false
		}
		for _, member := range entries {
			if oracleJSONReservedSingular(fd.MapValue(), member.value) {
				return true
			}
		}
		return false
	}
	if fd.IsList() {
		items, ok := node.(oracleJSONArray)
		if !ok {
			return false
		}
		for _, item := range items {
			if oracleJSONReservedSingular(fd, item) {
				return true
			}
		}
		return false
	}
	return oracleJSONReservedSingular(fd, node)
}

func oracleJSONReservedSingular(fd protoreflect.FieldDescriptor, node any) bool {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return oracleJSONReserved(fd.Message(), node)
	case protoreflect.EnumKind:
		enum := fd.Enum()
		switch value := node.(type) {
		case string:
			for _, candidate := range enumname.Candidates(enum, value) {
				if enum.Values().ByName(protoreflect.Name(candidate)) != nil {
					return false // resolves to a declared value: not unknown
				}
			}
			for _, candidate := range enumname.Candidates(enum, value) {
				if enum.ReservedNames().Has(protoreflect.Name(candidate)) {
					return true
				}
			}
		case oracleJSONNumber:
			if number, ok := oracleJSONEnumNumber(string(value)); ok &&
				enum.ReservedRanges().Has(number) {
				return true
			}
		}
	}
	return false
}

// oracleJSONEnumNumber asks protojson itself what an enum number spelling
// decodes to, so the oracle is independent of the production number parser
// and includes 5.0, 5e0 and 5E+0 while refusing digits protojson refuses.
// A numeric enum value is accepted at any int32 regardless of the enum's
// declared values; Event.pause_transition is only a carrier for the spelling.
func oracleJSONEnumNumber(raw string) (protoreflect.EnumNumber, bool) {
	message := &orkstackv1.Event{}
	body := []byte(`{"pauseTransition":` + raw + `}`)
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, message); err != nil {
		return 0, false
	}
	return protoreflect.EnumNumber(message.GetPauseTransition()), true
}

// oracleBinaryReservedWire inspects the raw wire before proto.Unmarshal can
// discard duplicate occurrences: every known enum field occurrence (singular,
// oneof, repeated packed or unpacked, nested and map entry) and every unknown
// field number a message reserves counts. google.protobuf.* payloads are
// opaque, so Any is never expanded.
func oracleBinaryReservedWire(data []byte, md protoreflect.MessageDescriptor) bool {
	if md == nil || len(data) == 0 || strings.HasPrefix(string(md.FullName()), "google.protobuf.") {
		return false
	}
	fields := md.Fields()
	enumReserved := func(fd protoreflect.FieldDescriptor, raw uint64) bool {
		enum := fd.Enum()
		return enum != nil && enum.ReservedRanges().Len() > 0 &&
			enum.ReservedRanges().Has(protoreflect.EnumNumber(int32(raw)))
	}
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return false
		}
		data = data[n:]
		fd := fields.ByNumber(number)
		if fd == nil && md.ReservedRanges().Has(number) {
			return true
		}
		switch typ {
		case protowire.VarintType:
			value, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return false
			}
			if fd != nil && fd.Kind() == protoreflect.EnumKind && enumReserved(fd, value) {
				return true
			}
			data = data[m:]
		case protowire.BytesType:
			value, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return false
			}
			if fd != nil {
				switch {
				case fd.IsList() && fd.Kind() == protoreflect.EnumKind:
					for len(value) > 0 {
						raw, pn := protowire.ConsumeVarint(value)
						if pn < 0 {
							return false
						}
						if enumReserved(fd, raw) {
							return true
						}
						value = value[pn:]
					}
				case fd.Message() != nil:
					if oracleBinaryReservedWire(value, fd.Message()) {
						return true
					}
				}
			}
			data = data[m:]
		case protowire.Fixed32Type:
			_, m := protowire.ConsumeFixed32(data)
			if m < 0 {
				return false
			}
			data = data[m:]
		case protowire.Fixed64Type:
			_, m := protowire.ConsumeFixed64(data)
			if m < 0 {
				return false
			}
			data = data[m:]
		case protowire.StartGroupType:
			group, m := protowire.ConsumeGroup(number, data)
			if m < 0 {
				return false
			}
			if fd != nil && fd.Message() != nil && oracleBinaryReservedWire(group, fd.Message()) {
				return true
			}
			data = data[m:]
		default:
			m := protowire.ConsumeFieldValue(number, typ, data)
			if m < 0 {
				return false
			}
			data = data[m:]
		}
	}
	return false
}

// tolerantSyntaxOK reports whether the duplicate-tolerant jsontext decoder
// accepts data as one JSON value. A body it refuses must never be accepted.
func tolerantSyntaxOK(data []byte) bool {
	decoder := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	if err := decoder.SkipValue(); err != nil {
		return false
	}
	_, err := decoder.ReadToken()
	return errors.Is(err, io.EOF)
}

// FuzzAPICodecUnmarshal fuzzes both codecs on the reserved-field rule:
//   - no panic;
//   - a JSON body is refused reserved exactly when a reserved key, reserved
//     enum name under any accepted spelling, or reserved number occurs where
//     the walk reaches; binary likewise for unknown and enum numbers;
//   - an accepted JSON body decodes exactly as today's DiscardUnknown decode;
//   - a body the tolerant parse refuses is never accepted;
//   - JSON and binary encodings of one value are refused or accepted alike;
//   - nested Any is never expanded;
//   - every refusal text is bounded, holds no C0/C1 control rune and cannot
//     begin a rendered line.
func FuzzAPICodecUnmarshal(f *testing.F) {
	fixture := newReservedFixture(f)
	messages := []fuzzReservedMessage{
		{md: (&orkstackv1.Event{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.Event{} }},
		{md: (&orkstackv1.Run{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.Run{} }},
		{md: (&orkstackv1.TaskRun{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.TaskRun{} }},
		{md: (&orkstackv1.ListRunsRequest{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.ListRunsRequest{} }},
		{md: (&orkstackv1.EventSource{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.EventSource{} }},
		{md: (&orkstackv1.FireScheduleRequest{}).ProtoReflect().Descriptor(), newMessage: func() proto.Message { return &orkstackv1.FireScheduleRequest{} }},
		{md: fixture.root, newMessage: func() proto.Message { return fixture.newMessage(fixture.root) }},
	}
	// Seed binary wires.
	eventReservedField := appendWireVarint(nil, 14, 1)
	eventReservedEnum := appendWireVarint(nil, 13, 2)
	eventUnreserved := appendWireVarint(appendWireBytes(nil, 1, []byte("ork-1")), 99, 1)
	taskRunReserved := appendWireVarint(nil, 34, 1)
	runNestedReserved := appendWireBytes(nil, 8, taskRunReserved)
	fixtureRootAnyWire := func() []byte {
		anyMsg := &anypb.Any{TypeUrl: "type.googleapis.com/orkstack.v1.Run", Value: appendWireVarint(nil, 34, 1)}
		root := fixture.newMessage(fixture.root)
		root.Set(fixture.root.Fields().ByName("any_payload"), protoreflect.ValueOfMessage(anyMsg.ProtoReflect()))
		wire, err := proto.Marshal(root)
		if err != nil {
			f.Fatalf("seed marshal: %v", err)
		}
		return wire
	}()
	var fixtureManyReserved []byte
	for number := 20; number <= 30; number++ {
		fixtureManyReserved = appendWireVarint(fixtureManyReserved, number, 1)
	}
	// Duplicate enum occurrences that proto.Unmarshal would overwrite (last
	// one wins, or clear a oneof's earlier member) must still be refused.
	overlapReservedThenAllowed := appendWireVarint(appendWireVarint(nil, 3, 5), 3, 1)
	overlapAllowedThenReserved := appendWireVarint(appendWireVarint(nil, 3, 1), 3, 5)
	eventEnumReservedThenAllowed := appendWireVarint(appendWireVarint(nil, 13, 2), 13, 1)
	eventEnumAllowedThenReserved := appendWireVarint(appendWireVarint(nil, 13, 1), 13, 2)
	fixtureStateReservedThenAllowed := appendWireVarint(appendWireVarint(nil, 7, 2), 7, 1)
	fixtureStateAllowedThenReserved := appendWireVarint(appendWireVarint(nil, 7, 1), 7, 2)
	fixtureNestedMergedReservedFirst := appendWireBytes(
		appendWireBytes(nil, 1, appendWireVarint(nil, 2, 2)),
		1, appendWireVarint(nil, 2, 1))
	fixtureOneofReservedThenAllowed := appendWireVarint(appendWireVarint(nil, 12, 2), 13, 1)
	fixtureOneofAllowedThenReserved := appendWireVarint(appendWireVarint(nil, 12, 1), 13, 2)
	fixtureOneofSameMember := appendWireVarint(appendWireVarint(nil, 12, 2), 12, 1)
	mapEntry := func(value uint64) []byte {
		entry := appendWireBytes(nil, 1, []byte("a"))
		return appendWireVarint(entry, 2, value)
	}
	fixtureMapReservedThenAllowed := appendWireBytes(
		appendWireBytes(nil, 9, mapEntry(2)), 9, mapEntry(1))
	fixtureMapAllowedThenReserved := appendWireBytes(
		appendWireBytes(nil, 9, mapEntry(1)), 9, mapEntry(2))
	fixturePackedReserved := appendWireBytes(nil, 8, []byte{2, 1})
	fixtureEnumUpperReserved := appendWireVarint(nil, 7, 7)
	fixtureEnumUpperAllowed := appendWireVarint(nil, 7, 8)
	fixtureFieldEndReserved := appendWireVarint(nil, 30, 1)
	fixtureFieldEndAllowed := appendWireVarint(nil, 31, 1)
	depth := 150
	deepJSON := strings.Repeat(`{"child":`, depth) + `{"id":"leaf"}` + strings.Repeat(`}`, depth)
	seeds := []struct {
		which uint8
		json  string
		wire  []byte
	}{
		{6, deepJSON, nil},
		{0, `{}`, nil},
		{0, `{"runId":"ork-1","pauseTransition":"CHANGED"}`, eventReservedEnum},
		{0, `{"pauseTransition":"PAUSE_TRANSITION_CHANGED"}`, eventReservedField},
		{0, `{"pauseTransition":"pause-transition-changed"}`, nil},
		{0, `{"pauseTransition":2}`, eventReservedEnum},
		{0, `{"pauseTransition":2.0}`, nil},
		{0, `{"pauseTransition":2e0}`, nil},
		{0, `{"pauseTransition":2E+0}`, nil},
		{0, `{"pauseTransition":2.5}`, nil},
		{0, `{"pauseTransition":1e100}`, nil},
		{0, `{"pauseTransition":2,"pauseTransition":1}`, nil},
		{0, `{"pauseTransition":1,"pauseTransition":2}`, nil},
		{0, `{"pauseTransition":2.0,"pauseTransition":1}`, nil},
		{0, `{"pauseTransition":1,"pauseTransition":2e0}`, nil},
		{0, `{"pauseTransition":"CHANGED","pauseTransition":"PAUSED"}`, nil},
		{0, `{"pauseTransition":"PAUSED","pauseTransition":"CHANGED"}`, nil},
		{0, `{"pauseTransition":"A_VALUE_FROM_THE_FUTURE"}`, eventUnreserved},
		{0, `{}`, eventEnumReservedThenAllowed},
		{0, `{}`, eventEnumAllowedThenReserved},
		{0, `{"runId":"ork-1","x":1,"x":2}`, nil},
		{0, `{"runId":"\ud800"}`, nil},
		{1, `{"taskRuns":[{"wake_at":1}]}`, runNestedReserved},
		{1, `{"taskRuns":[{"fromSeq":1}]}`, nil},
		{1, `{"input":{"data":{"from_seq":1}}}`, nil},
		{1, `{"unknown":1,"unknown":2}`, nil},
		{2, `{"wake_at":1}`, taskRunReserved},
		{3, `{"status":"RUNNING"}`, nil},
		{3, `{"status":"RUNNING","status":"FAILED"}`, nil},
		{4, `{"with":{"from_seq":1}}`, nil},
		{4, `{"map":{"a":{"from_seq":1}}}`, nil},
		{4, `{}`, fixtureRootAnyWire},
		{5, `{"overlap":"TERMINATE_OTHER"}`, nil},
		{5, `{"overlap":5}`, nil},
		{5, `{"overlap":5.0}`, nil},
		{5, `{"overlap":5e0}`, nil},
		{5, `{"overlap":5E+0}`, nil},
		{5, `{"overlap":5.5}`, nil},
		{5, `{"overlap":1e100}`, nil},
		{5, `{"overlap":5,"overlap":1}`, nil},
		{5, `{"overlap":1,"overlap":5.0}`, nil},
		{5, `{}`, overlapReservedThenAllowed},
		{5, `{}`, overlapAllowedThenReserved},
		{6, `{"from_seq":1}`, fixtureManyReserved},
		{6, `{"fromSeq":1}`, nil},
		{6, `{"from_seq":1,"from_seq":2}`, nil},
		{6, `{"grants":{"a":{"from_seq":1}}}`, nil},
		{6, `{"grants":{"from_seq":{"name":"x"}}}`, nil},
		{6, `{"modes":{"a":"CHANGED"}}`, nil},
		{6, `{"modes":{"a":2}}`, nil},
		{6, `{"modes":{"a":2.0}}`, nil},
		{6, `{"modes":{"a":2},"modes":{"a":1}}`, nil},
		{6, `{"modes":{"a":1},"modes":{"a":2.0}}`, nil},
		{6, `{"modes":{"a":2,"a":1}}`, nil},
		{6, `{"modes":{"a":1,"a":2.0}}`, nil},
		{6, `{"states":[2e0]}`, nil},
		{6, `{"states":[2e0],"states":[1]}`, nil},
		{6, `{"states":[1],"states":[2.0]}`, nil},
		{6, `{"child":{"state":6E+0}}`, nil},
		{6, `{"child":{"state":2,"state":1}}`, nil},
		{6, `{"child":{"state":1,"state":2.0}}`, nil},
		{6, `{"state":1,"state":2.0}`, nil},
		{6, `{"state":2.0,"state":1}`, nil},
		{6, `{}`, fixtureStateReservedThenAllowed},
		{6, `{}`, fixtureStateAllowedThenReserved},
		{6, `{}`, fixtureNestedMergedReservedFirst},
		{6, `{}`, fixtureOneofReservedThenAllowed},
		{6, `{}`, fixtureOneofAllowedThenReserved},
		{6, `{}`, fixtureOneofSameMember},
		{6, `{}`, fixtureMapReservedThenAllowed},
		{6, `{}`, fixtureMapAllowedThenReserved},
		{6, `{}`, fixturePackedReserved},
		{6, `{"state":7}`, nil},
		{6, `{"state":8}`, nil},
		{6, `{}`, fixtureEnumUpperReserved},
		{6, `{}`, fixtureEnumUpperAllowed},
		{6, `{}`, fixtureFieldEndReserved},
		{6, `{}`, fixtureFieldEndAllowed},
		{6, `{"states":["OLD_MODE_KEEP"]}`, nil},
		{6, `{"data":{"from_seq":1}}`, nil},
		{6, `{"anyPayload":{"@type":"type.googleapis.com/orkstack.v1.Run","pause_slot_kept":true}}`, fixtureRootAnyWire},
		{6, `{"children":[{"id":"a"},{"fromSeq":1}]}`, nil},
		{6, `{}`, nil},
	}
	for _, seed := range seeds {
		f.Add(seed.which, []byte(seed.json), seed.wire)
	}
	// Every message choice at least once with empty inputs.
	for i := range messages {
		f.Add(uint8(i), []byte(`{}`), []byte{})
	}

	options := protojson.UnmarshalOptions{DiscardUnknown: true}
	f.Fuzz(func(t *testing.T, which uint8, data []byte, wire []byte) {
		choice := messages[int(which)%len(messages)]

		// JSON decode.
		jsonMessage := choice.newMessage()
		jsonErr := (jsonCodec{name: codecNameJSON}).Unmarshal(data, jsonMessage)
		checkRefusalText(t, jsonErr)
		if jsonErr == nil && !tolerantSyntaxOK(data) {
			t.Fatalf("accepted %q, which the tolerant parse refuses", data)
		}
		if err := dsl.CheckJSONText(data); err == nil {
			if tree, parsed := parseOracleJSON(data); parsed {
				wantReserved := oracleJSONReserved(choice.md, tree)
				_, gotReserved := isReservedError(jsonErr)
				if wantReserved != gotReserved {
					t.Fatalf("JSON %q: oracle reserved=%v, codec error=%v", data, wantReserved, jsonErr)
				}
			} else if _, gotReserved := isReservedError(jsonErr); gotReserved {
				t.Fatalf("JSON %q: codec returned a reserved refusal for unparsable input: %v", data, jsonErr)
			}
		} else if _, gotReserved := isReservedError(jsonErr); gotReserved {
			t.Fatalf("JSON %q: reserved refusal for text CheckJSONText refuses: %v", data, jsonErr)
		}
		if jsonErr == nil {
			baseline := choice.newMessage()
			if err := oldUnmarshalJSON(options, data, baseline); err != nil {
				t.Fatalf("JSON %q: new codec accepted, today's decode refused: %v", data, err)
			}
			if !proto.Equal(jsonMessage, baseline) {
				t.Fatalf("JSON %q: new codec decoded %v, today's decode %v", data, jsonMessage, baseline)
			}
		}

		// Binary decode against the independent oracle.
		binaryMessage := choice.newMessage()
		protoErr := (protoCodec{}).Unmarshal(wire, binaryMessage)
		checkRefusalText(t, protoErr)
		oracleMessage := choice.newMessage()
		if err := proto.Unmarshal(wire, oracleMessage); err == nil {
			wantReserved := oracleBinaryReservedWire(wire, choice.md)
			_, gotReserved := isReservedError(protoErr)
			if wantReserved != gotReserved {
				t.Fatalf("binary %x: oracle reserved=%v, codec error=%v", wire, wantReserved, protoErr)
			}
		} else if _, gotReserved := isReservedError(protoErr); gotReserved {
			t.Fatalf("binary %x: reserved refusal for malformed wire: %v", wire, protoErr)
		}

		// The JSON and binary encodings of one value agree.
		value := choice.newMessage()
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(wire, value); err != nil {
			return
		}
		binaryBytes, err := proto.Marshal(value)
		if err != nil {
			return
		}
		jsonBytes, err := protojson.Marshal(value)
		if err != nil {
			return
		}
		jsonSym := (jsonCodec{name: codecNameJSON}).Unmarshal(jsonBytes, choice.newMessage())
		binSym := (protoCodec{}).Unmarshal(binaryBytes, choice.newMessage())
		checkRefusalText(t, jsonSym)
		checkRefusalText(t, binSym)
		_, jsonReserved := isReservedError(jsonSym)
		_, binReserved := isReservedError(binSym)
		if (jsonSym == nil) != (binSym == nil) || jsonReserved != binReserved {
			t.Fatalf("same value %v: JSON encoding %s decoded %v, binary encoding decoded %v", value, jsonBytes, jsonSym, binSym)
		}

		// A nested Any must never be expanded: this wire's Any names Run and
		// holds Run's reserved field 34 inside its opaque value bytes. For the
		// fixture root the wire is accepted; another root whose own reserved
		// range covers field 10 (EventSource reserves 7..12) may correctly
		// refuse its own unknown-reserved field, but that refusal must never
		// name Run, the message inside the opaque Any.
		if bytes.Equal(wire, fixtureRootAnyWire) {
			_, refused := isReservedError(protoErr)
			if choice.md == fixture.root {
				if refused {
					t.Fatalf("binary Any payload was expanded and refused: %v", protoErr)
				}
			} else if refused && strings.Contains(protoErr.Error(), "orkstack.v1.Run") {
				t.Fatalf("binary Any payload was expanded and named an inner message: %v", protoErr)
			}
		}
	})
}
