package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode"

	"connectrpc.com/connect"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/telemetry"
)

func mustReserved(t *testing.T, err error) *reservedError {
	t.Helper()
	if err == nil {
		t.Fatal("request was accepted; want a reserved-field refusal")
	}
	var refused *reservedError
	if !errors.As(err, &refused) {
		t.Fatalf("error = %T %v; want *reservedError", err, err)
	}
	if strings.Contains(refused.Error(), "invalid JSON") {
		t.Errorf("reserved refusal = %q; must not report invalid JSON", refused.Error())
	}
	return refused
}

func unmarshalFixtureJSON(f *reservedFixture, body string) error {
	return UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, []byte(body), f.newMessage(f.root))
}

func TestAPI_ReservedFieldIsRefusedInEitherSpelling(t *testing.T) {
	f := newReservedFixture(t)
	for _, tc := range []struct {
		name, body, wantField, wantMessage string
	}{
		{"proto spelling at top level", `{"from_seq":1}`, `"from_seq"`, "orkstack.api.test.Fixture"},
		{"JSON spelling at top level", `{"fromSeq":1}`, `"fromSeq"`, "orkstack.api.test.Fixture"},
		{"proto spelling nested", `{"child":{"from_seq":1}}`, `"from_seq"`, "orkstack.api.test.Fixture.Child"},
		{"JSON spelling nested", `{"child":{"fromSeq":1}}`, `"fromSeq"`, "orkstack.api.test.Fixture.Child"},
		{"repeated nested", `{"children":[{"id":"a"},{"from_seq":1}]}`, `"from_seq"`, "orkstack.api.test.Fixture.Child"},
		{"repeated nested JSON spelling", `{"children":[{"fromSeq":1}]}`, `"fromSeq"`, "orkstack.api.test.Fixture.Child"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refused := mustReserved(t, unmarshalFixtureJSON(f, tc.body))
			if !strings.Contains(refused.Error(), "the field "+tc.wantField) {
				t.Errorf("refusal = %q; want it to name %s", refused.Error(), tc.wantField)
			}
			if !strings.Contains(refused.Error(), tc.wantMessage) {
				t.Errorf("refusal = %q; want it to name message %s", refused.Error(), tc.wantMessage)
			}
		})
	}
}

func TestAPI_ServerStreamRefusalIsCountedOnce(t *testing.T) {
	f := newReservedFixture(t)
	reader := sdkmetric.NewManualReader()
	metrics, err := telemetry.NewRPCMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err != nil {
		t.Fatal(err)
	}
	inputInit := func(spec connect.Spec, msg any) error {
		dynamic, ok := msg.(*dynamicpb.Message)
		if !ok {
			return nil
		}
		md, ok := spec.Schema.(protoreflect.MethodDescriptor)
		if !ok {
			return fmt.Errorf("schema is %T", spec.Schema)
		}
		*dynamic = *dynamicpb.NewMessage(md.Input())
		return nil
	}
	outputInit := func(spec connect.Spec, msg any) error {
		dynamic, ok := msg.(*dynamicpb.Message)
		if !ok {
			return nil
		}
		md, ok := spec.Schema.(protoreflect.MethodDescriptor)
		if !ok {
			return fmt.Errorf("schema is %T", spec.Schema)
		}
		*dynamic = *dynamicpb.NewMessage(md.Output())
		return nil
	}
	var called atomic.Bool
	opts := append(HandlerOptions(metrics),
		connect.WithSchema(f.method),
		connect.WithRequestInitializer(inputInit),
	)
	handler := connect.NewServerStreamHandler[dynamicpb.Message, dynamicpb.Message](
		"/orkstack.api.test.FixtureService/Stream",
		func(context.Context, *connect.Request[dynamicpb.Message], *connect.ServerStream[dynamicpb.Message]) error {
			called.Store(true)
			return nil
		},
		opts...,
	)
	mux := http.NewServeMux()
	mux.Handle("/orkstack.api.test.FixtureService/Stream", handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := connect.NewClient[dynamicpb.Message, dynamicpb.Message](
		server.Client(),
		server.URL+"/orkstack.api.test.FixtureService/Stream",
		connect.WithSchema(f.method),
		connect.WithCodec(rawJSONCodec{body: []byte(`{"fromSeq":1}`)}),
		connect.WithResponseInitializer(outputInit),
	)
	stream, err := client.CallServerStream(context.Background(), connect.NewRequest(dynamicpb.NewMessage(f.root)))
	if err == nil {
		if stream.Receive() {
			t.Fatal("stream delivered a message")
		}
		err = stream.Err()
	}
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("stream call = %v (code %v); want invalid_argument", err, connect.CodeOf(err))
	}
	if err == nil || !strings.Contains(err.Error(), `the field "fromSeq" was removed from "orkstack.api.test.Fixture"`) {
		t.Fatalf("stream refusal = %v; want it to name fromSeq and Fixture", err)
	}
	if called.Load() {
		t.Error("the streaming handler ran despite the refused request")
	}

	// The refusal is counted once, by message name, with no procedure.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var count uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != telemetry.RequestRefusedReservedMetric {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				count += uint64(dp.Value)
				if v, ok := dp.Attributes.Value(telemetry.AttrMessage); !ok || v.AsString() != "orkstack.api.test.Fixture" {
					t.Errorf("refusal metric message attribute = %v, %v; want orkstack.api.test.Fixture", v, ok)
				}
				if _, ok := dp.Attributes.Value(telemetry.AttrRPCService); ok {
					t.Error("refusal metric carries a service/procedure attribute")
				}
				if _, ok := dp.Attributes.Value(telemetry.AttrRPCMethod); ok {
					t.Error("refusal metric carries a method attribute")
				}
			}
		}
	}
	if count != 1 {
		t.Fatalf("%s counted %d times, want once", telemetry.RequestRefusedReservedMetric, count)
	}
}

// rawJSONCodec lets a test client put an exact JSON body on the wire,
// including a key no Go message can represent, for a server streaming call.
type rawJSONCodec struct{ body []byte }

func (c rawJSONCodec) Name() string                { return "json" }
func (c rawJSONCodec) Marshal(any) ([]byte, error) { return c.body, nil }
func (c rawJSONCodec) Unmarshal([]byte, any) error {
	return errors.New("unexpected response message")
}

func TestAPI_ReservedEnumValueIsRefusedInEveryAcceptedSpelling(t *testing.T) {
	eventJSON := func(field string) string {
		return fmt.Sprintf(`{"runId":"ork-1","pauseTransition":%s}`, field)
	}
	for _, tc := range []struct {
		name, field, want string
	}{
		{"as sent", `"PAUSE_TRANSITION_CHANGED"`, `"PAUSE_TRANSITION_CHANGED"`},
		{"short", `"CHANGED"`, `"CHANGED"`},
		{"lower case", `"changed"`, `"changed"`},
		{"lower case short", `"pause_transition_changed"`, `"pause_transition_changed"`},
		{"hyphenated", `"pause-transition-changed"`, `"pause-transition-changed"`},
		{"number in reserved range", `2`, `the enum value 2`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := &orkstackv1.Event{}
			err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, []byte(eventJSON(tc.field)), event)
			refused := mustReserved(t, err)
			if !strings.Contains(refused.Error(), tc.want) {
				t.Errorf("refusal = %q; want %s", refused.Error(), tc.want)
			}
			if !strings.Contains(refused.Error(), "orkstack.v1.PauseTransition") {
				t.Errorf("refusal = %q; want enum PauseTransition named", refused.Error())
			}
		})
	}
	// The reserved name and number of a second enum, through a request message.
	for _, tc := range []struct{ name, field, want string }{
		{"OverlapPolicy as sent", `"OVERLAP_POLICY_TERMINATE_OTHER"`, `"OVERLAP_POLICY_TERMINATE_OTHER"`},
		{"OverlapPolicy short", `"TERMINATE_OTHER"`, `"TERMINATE_OTHER"`},
		{"OverlapPolicy lower", `"terminate-other"`, `"terminate-other"`},
		{"OverlapPolicy reserved number", `5`, `the enum value 5`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &orkstackv1.FireScheduleRequest{}
			body := fmt.Sprintf(`{"name":"nightly","overlap":%s}`, tc.field)
			refused := mustReserved(t, UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, []byte(body), req))
			if !strings.Contains(refused.Error(), tc.want) || !strings.Contains(refused.Error(), "orkstack.v1.OverlapPolicy") {
				t.Errorf("refusal = %q; want %s and OverlapPolicy", refused.Error(), tc.want)
			}
		})
	}
}

// jsonEnumNumber interprets numbers exactly as protojson's enum decoder does:
// a fraction or exponent that yields an exact int32 reaches the same enum
// number as its plain spelling, while a fractional or out-of-range number
// protojson refuses is not accepted. 0e... is zero before the exponent is read.
func TestAPI_ReservedEnumNumberMatchesProtojsonSpelling(t *testing.T) {
	for _, tc := range []struct {
		raw    string
		number protoreflect.EnumNumber
		ok     bool
	}{
		{"0", 0, true},
		{"-0", 0, true},
		{"0.00", 0, true},
		{"0e99999999999999999999", 0, true},
		{"5", 5, true},
		{"5.0", 5, true},
		{"5e0", 5, true},
		{"5E+0", 5, true},
		{"5.000e0", 5, true},
		{"50e-1", 5, true},
		{"0.5e1", 5, true},
		{"0.005e3", 5, true},
		{"5.5", 0, false},
		{"5e-1", 0, false},
		{"1.0e-1", 0, false},
		{"10e-2", 0, false},
		{"100e-2", 1, true},
		{"1e100", 0, false},
		{"1e-100", 0, false},
		{"2147483647", 2147483647, true},
		{"2147483648", 0, false},
		{"-2147483648", -2147483648, true},
		{"-2147483649", 0, false},
		{"0.000000000000000000001e21", 0, false},
	} {
		number, ok := jsonEnumNumber(tc.raw)
		oracle, oracleOK := oracleJSONEnumNumber(tc.raw)
		if number != tc.number || ok != tc.ok || oracle != number || oracleOK != ok {
			t.Errorf("jsonEnumNumber(%q) = (%d, %v); protojson oracle = (%d, %v); want (%d, %v)",
				tc.raw, number, ok, oracle, oracleOK, tc.number, tc.ok)
		}
	}
}

func TestAPI_ReservedEnumNumberIsRefusedInEveryNumericSpelling(t *testing.T) {
	options := protojson.UnmarshalOptions{DiscardUnknown: true}
	for _, spelling := range []string{"5", "5.0", "5e0", "5E+0", "50e-1", "5.000e0", "0.5e1", "5.0e+0"} {
		t.Run("overlap "+spelling, func(t *testing.T) {
			body := []byte(`{"name":"nightly","overlap":` + spelling + `}`)
			refused := mustReserved(t, (jsonCodec{name: codecNameJSON}).Unmarshal(body, &orkstackv1.FireScheduleRequest{}))
			if !strings.Contains(refused.Error(), "the enum value 5") ||
				!strings.Contains(refused.Error(), "orkstack.v1.OverlapPolicy") {
				t.Errorf("refusal = %q; want enum value 5 of OverlapPolicy", refused.Error())
			}
		})
	}
	for _, spelling := range []string{"2", "2.0", "2e0", "2E+0", "20e-1", "0.2e1"} {
		t.Run("pause transition "+spelling, func(t *testing.T) {
			event := &orkstackv1.Event{}
			body := []byte(`{"runId":"ork-1","pauseTransition":` + spelling + `}`)
			refused := mustReserved(t, UnmarshalJSONOptions(options, body, event))
			if !strings.Contains(refused.Error(), "the enum value 2") ||
				!strings.Contains(refused.Error(), "orkstack.v1.PauseTransition") {
				t.Errorf("refusal = %q; want enum value 2 of PauseTransition", refused.Error())
			}
		})
	}
	// Nested, repeated, map-value and duplicate-key positions.
	f := newReservedFixture(t)
	for _, body := range []string{
		`{"state":2.0}`,
		`{"child":{"state":2e0}}`,
		`{"states":[2E+0]}`,
		`{"modes":{"a":2.0}}`,
		`{"state":1,"state":2.0}`,
	} {
		refused := mustReserved(t, unmarshalFixtureJSON(f, body))
		if !strings.Contains(refused.Error(), "the enum value 2") ||
			!strings.Contains(refused.Error(), "orkstack.api.test.OldMode") {
			t.Errorf("%s: refusal = %q; want enum value 2 of OldMode", body, refused.Error())
		}
	}
	// Exact non-reserved numbers are accepted; numbers protojson refuses get
	// protojson's own error, never a reserved refusal.
	for _, tc := range []struct {
		spelling string
		accepted bool
	}{
		{"4", true}, {"4.0", true}, {"4e0", true}, {"40e-1", true},
		{"0e99999999999999999999", true},
		{"5.5", false}, {"5e-1", false}, {"0.5", false},
		{"1e100", false}, {"2147483648", false}, {"-2147483649", false},
	} {
		body := []byte(`{"name":"nightly","overlap":` + tc.spelling + `}`)
		err := UnmarshalJSONOptions(options, body, &orkstackv1.FireScheduleRequest{})
		if _, refused := isReservedError(err); refused {
			t.Errorf("%s: reserved refusal = %v; want none", tc.spelling, err)
		}
		if tc.accepted && err != nil {
			t.Errorf("%s: error = %v; want accepted", tc.spelling, err)
		}
		if !tc.accepted && err == nil {
			t.Errorf("%s: accepted; protojson refuses it", tc.spelling)
		}
	}
}

// A reserved enum value is refused whichever duplicate occurrence carries it:
// the tolerant walk checks every occurrence even though the enum rewrite is
// skipped when a key is written twice.
func TestAPI_ReservedDuplicateEnumKeyInEitherOrder(t *testing.T) {
	options := protojson.UnmarshalOptions{DiscardUnknown: true}
	for _, body := range []string{
		`{"runId":"ork-1","pauseTransition":2,"pauseTransition":1}`,
		`{"runId":"ork-1","pauseTransition":1,"pauseTransition":2}`,
		`{"runId":"ork-1","pauseTransition":2.0,"pauseTransition":1}`,
		`{"runId":"ork-1","pauseTransition":1,"pauseTransition":2e0}`,
		`{"runId":"ork-1","pauseTransition":"CHANGED","pauseTransition":"PAUSED"}`,
		`{"runId":"ork-1","pauseTransition":"PAUSED","pauseTransition":"CHANGED"}`,
	} {
		event := &orkstackv1.Event{}
		refused := mustReserved(t, UnmarshalJSONOptions(options, []byte(body), event))
		if !strings.Contains(refused.Error(), "PauseTransition") {
			t.Errorf("%s: refusal = %q; want PauseTransition named", body, refused.Error())
		}
	}
	f := newReservedFixture(t)
	for _, body := range []string{
		`{"child":{"state":2,"state":1}}`,
		`{"child":{"state":1,"state":2.0}}`,
		`{"states":[2e0],"states":[1]}`,
		`{"states":[1],"states":[2.0]}`,
		`{"modes":{"a":2},"modes":{"a":1}}`,
		`{"modes":{"a":1},"modes":{"a":2.0}}`,
		`{"modes":{"a":2,"a":1}}`,
		`{"modes":{"a":1,"a":2.0}}`,
		`{"state":2.0,"state":1}`,
		`{"state":1,"state":2.0}`,
	} {
		refused := mustReserved(t, unmarshalFixtureJSON(f, body))
		if !strings.Contains(refused.Error(), "the enum value 2") ||
			!strings.Contains(refused.Error(), "OldMode") {
			t.Errorf("%s: refusal = %q; want enum value 2 of OldMode", body, refused.Error())
		}
	}
}

func TestAPI_ReservedFieldInAMapValueIsRefused(t *testing.T) {
	f := newReservedFixture(t)
	for _, tc := range []struct{ name, body, wantField, wantMessage string }{
		{"Grant proto spelling", `{"grants":{"a":{"from_seq":1}}}`, `"from_seq"`, "orkstack.api.test.Grant"},
		{"Grant JSON spelling", `{"grants":{"a":{"fromSeq":1}}}`, `"fromSeq"`, "orkstack.api.test.Grant"},
		{"MapRule proto spelling", `{"rules":{"a":{"old_rule":1}}}`, `"old_rule"`, "orkstack.api.test.MapRule"},
		{"MapRule JSON spelling", `{"rules":{"a":{"oldRule":1}}}`, `"oldRule"`, "orkstack.api.test.MapRule"},
		{"enum value name in a map", `{"modes":{"a":"OLD_MODE_CHANGED"}}`, `"OLD_MODE_CHANGED"`, "orkstack.api.test.OldMode"},
		{"enum value short name in a map", `{"modes":{"a":"CHANGED"}}`, `"CHANGED"`, "orkstack.api.test.OldMode"},
		{"enum value number in a map", `{"modes":{"a":2}}`, `the enum value 2`, "orkstack.api.test.OldMode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refused := mustReserved(t, unmarshalFixtureJSON(f, tc.body))
			if !strings.Contains(refused.Error(), tc.wantField) || !strings.Contains(refused.Error(), tc.wantMessage) {
				t.Errorf("refusal = %q; want %s and %s", refused.Error(), tc.wantField, tc.wantMessage)
			}
		})
	}
	// Map keys are never checked.
	msg := f.newMessage(f.root)
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"grants":{"from_seq":{"name":"ok"}},"modes":{"fromSeq":"OLD_MODE_KEEP"}}`), msg); err != nil {
		t.Fatalf("a reserved spelling used as a map key was refused: %v", err)
	}

	// The same through the binary codec: an unknown reserved number inside a
	// map value message, and a reserved enum number as a map value.
	grantBytes := appendWireVarint(nil, 20, 1)
	// Build map entry {key:"k", value:{unknown field 20}} by hand.
	entry := appendWireBytes(nil, 1, []byte("k"))
	entry = appendWireBytes(entry, 2, grantBytes)
	rootBytes := appendWireBytes(nil, 4, entry)
	refused := mustReserved(t, (protoCodec{}).Unmarshal(rootBytes, f.newMessage(f.root)))
	if !strings.Contains(refused.Error(), "field 20") || !strings.Contains(refused.Error(), "orkstack.api.test.Grant") {
		t.Errorf("binary map value refusal = %q; want field 20 of Grant", refused.Error())
	}

	// Map<string, enum> value 2 (reserved).
	modeEntry := appendWireBytes(nil, 1, []byte("k"))
	modeEntry = appendWireVarint(modeEntry, 2, 2)
	modeRoot := appendWireBytes(nil, 9, modeEntry)
	refused = mustReserved(t, (protoCodec{}).Unmarshal(modeRoot, f.newMessage(f.root)))
	if !strings.Contains(refused.Error(), "enum value 2") || !strings.Contains(refused.Error(), "OldMode") {
		t.Errorf("binary map enum refusal = %q; want enum value 2 of OldMode", refused.Error())
	}
}

func TestAPI_DuplicateUnknownKeysAreStillAccepted(t *testing.T) {
	// An object writing an unknown key twice is read by protojson with
	// DiscardUnknown as before; the tolerant tree only feeds the check, so
	// the body is still accepted and the known field is decoded.
	run := &orkstackv1.Run{}
	body := []byte(`{"id":"ork-1","x":1,"x":2}`)
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, body, run); err != nil {
		t.Fatalf("duplicate unknown keys refused: %v", err)
	}
	if run.GetId() != "ork-1" {
		t.Errorf("id = %q, want ork-1", run.GetId())
	}
	f := newReservedFixture(t)
	fixtureMsg := f.newMessage(f.root)
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"child":{"unknown":1,"unknown":2},"unknown":3,"unknown":4}`), fixtureMsg); err != nil {
		t.Fatalf("nested duplicate unknown keys refused: %v", err)
	}
}

func TestAPI_ReservedKeyWrittenTwiceIsRefused(t *testing.T) {
	f := newReservedFixture(t)
	for _, body := range []string{
		`{"from_seq":1,"from_seq":2}`,
		`{"fromSeq":1,"fromSeq":2}`,
		`{"unknown":1,"unknown":2,"from_seq":3}`,
		`{"children":[{"from_seq":1},{"fromSeq":2}]}`,
	} {
		refused := mustReserved(t, unmarshalFixtureJSON(f, body))
		if !strings.Contains(refused.Error(), "was removed from") {
			t.Errorf("refusal = %q; want the removed-field sentence", refused.Error())
		}
	}
}

func TestAPI_ProtojsonNeverAcceptsWhatTheWalkCouldNotParse(t *testing.T) {
	// jsontext's nesting ceiling is 10,000. With protojson's recursion limit
	// raised past it, protojson accepts this body while the tolerant tree
	// parse refuses it; the guard must still refuse it, as invalid JSON.
	const depth = 10001
	deep := `{"input":{"data":` + strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth) + `}}`
	options := protojson.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 20000}
	plain := &orkstackv1.Run{}
	if err := options.Unmarshal([]byte(deep), plain); err != nil {
		t.Fatalf("control: protojson with a high recursion limit refuses the body: %v", err)
	}
	err := UnmarshalJSONOptions(options, []byte(deep), &orkstackv1.Run{})
	if err == nil || err.Error() != "invalid JSON" {
		t.Fatalf("UnmarshalJSONOptions(deep) = %v; want the invalid JSON refusal", err)
	}
	// Every body the walk refuses that protojson also refuses gets protojson's
	// own diagnostic, not a nil error.
	for _, body := range []string{`{"id":`, `{"id":"a"} trailing`, `{"id":"\ud800"}`, "{\"id\":\"\xff\"}"} {
		if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, []byte(body), &orkstackv1.Run{}); err == nil {
			t.Fatalf("UnmarshalJSONOptions(%q) was accepted", body)
		}
	}
}

func TestAPI_ReservedRefusalIsNotInvalidJSON(t *testing.T) {
	f := newReservedFixture(t)
	err := unmarshalFixtureJSON(f, `{"from_seq":1}`)
	refused := mustReserved(t, err)
	want := `the field "from_seq" was removed from "orkstack.api.test.Fixture"; this release does not accept it`
	if refused.Error() != want {
		t.Errorf("refusal = %q; want %q", refused.Error(), want)
	}
	// The codec keeps the typed refusal (and Connect maps it to
	// INVALID_ARGUMENT), never protojson's diagnostic and never "invalid JSON".
	codec := jsonCodec{name: codecNameJSON}
	codecErr := codec.Unmarshal([]byte(`{"from_seq":1}`), f.newMessage(f.root))
	var codecRefused *reservedError
	if !errors.As(codecErr, &codecRefused) || codecRefused.Error() != want {
		t.Fatalf("codec.Unmarshal = %T %v; want the reserved refusal %q", codecErr, codecErr, want)
	}
}

func TestAPI_MarshalPathRunsNoReservedCheck(t *testing.T) {
	f := newReservedFixture(t)
	// The walk with the reserved check off is the marshal path: a tree holding
	// a reserved key is re-encoded, not refused.
	body := []byte(`{"from_seq":1,"child":{"fromSeq":2},"state":"OLD_MODE_KEEP"}`)
	rewritten, err := rewriteEnums(body, f.root, enumname.Short)
	if err != nil {
		t.Fatalf("marshal walk refused a reserved key: %v", err)
	}
	if !strings.Contains(string(rewritten), `"from_seq"`) || !strings.Contains(string(rewritten), `"KEEP"`) {
		t.Errorf("rewritten = %s; want reserved key preserved and enum shortened", rewritten)
	}
	// And a user Struct key that is a reserved spelling survives MarshalJSON.
	data, err := structpb.NewStruct(map[string]any{"from_seq": 1, "pauseTransition": "PAUSE_TRANSITION_CHANGED"})
	if err != nil {
		t.Fatal(err)
	}
	run := &orkstackv1.Run{Id: "ork-1", Input: &orkstackv1.Payload{Data: data}}
	encoded, err := MarshalJSON(run)
	if err != nil {
		t.Fatalf("MarshalJSON refused a user key named like a reserved field: %v", err)
	}
	if !strings.Contains(string(encoded), `"from_seq"`) {
		t.Errorf("MarshalJSON output lost the user key: %s", encoded)
	}
}

func TestAPI_ReservedBinaryNumberIsRefused(t *testing.T) {
	// Top level: Event reserves field number 14.
	top := appendWireVarint(nil, 14, 1)
	refused := mustReserved(t, (protoCodec{}).Unmarshal(top, &orkstackv1.Event{}))
	if !strings.Contains(refused.Error(), "field 14") || !strings.Contains(refused.Error(), "orkstack.v1.Event") {
		t.Errorf("top-level refusal = %q; want field 14 of Event", refused.Error())
	}
	// Nested: Run.task_runs[0] (TaskRun) reserves field number 34.
	taskRun := appendWireVarint(nil, 34, 7)
	runBytes := appendWireBytes(nil, 8, taskRun)
	refused = mustReserved(t, (protoCodec{}).Unmarshal(runBytes, &orkstackv1.Run{}))
	if !strings.Contains(refused.Error(), "field 34") || !strings.Contains(refused.Error(), "orkstack.v1.TaskRun") {
		t.Errorf("nested refusal = %q; want field 34 of TaskRun", refused.Error())
	}
	// A reserved enum number inside a known enum field: Event.pause_transition
	// = 13, reserved PauseTransition number 2.
	eventEnum := appendWireVarint(nil, 13, 2)
	refused = mustReserved(t, (protoCodec{}).Unmarshal(eventEnum, &orkstackv1.Event{}))
	if !strings.Contains(refused.Error(), "enum value 2") || !strings.Contains(refused.Error(), "PauseTransition") {
		t.Errorf("enum refusal = %q; want enum value 2 of PauseTransition", refused.Error())
	}
	// The reserved number of a repeated enum element and a map value enum in
	// the fixture schema.
	f := newReservedFixture(t)
	repeatedEnum := appendWireVarint(nil, 8, 2)
	refused = mustReserved(t, (protoCodec{}).Unmarshal(repeatedEnum, f.newMessage(f.root)))
	if !strings.Contains(refused.Error(), "enum value 2") || !strings.Contains(refused.Error(), "OldMode") {
		t.Errorf("repeated enum refusal = %q; want enum value 2 of OldMode", refused.Error())
	}
	// Unknown numbers in a contiguous reserved range list numbers, capped at 8.
	var many []byte
	for number := 20; number <= 30; number++ {
		many = appendWireVarint(many, number, 1)
	}
	refused = mustReserved(t, (protoCodec{}).Unmarshal(many, f.newMessage(f.root)))
	if !strings.Contains(refused.Error(), "and 3 more") {
		t.Errorf("binary list refusal = %q; want it capped at 8 with \"and 3 more\"", refused.Error())
	}
	if strings.Count(refused.Error(), ",") != 7 {
		t.Errorf("binary list refusal = %q; want exactly eight numbers listed", refused.Error())
	}
	// Repeating one reserved number does not make the list grow.
	repeated := appendWireVarint(appendWireVarint(appendWireVarint(nil, 20, 1), 20, 2), 20, 3)
	refused = mustReserved(t, (protoCodec{}).Unmarshal(repeated, f.newMessage(f.root)))
	if !strings.Contains(refused.Error(), "the field 20 was removed") || strings.Contains(refused.Error(), "more") {
		t.Errorf("repeated number refusal = %q; want one field 20 and no more", refused.Error())
	}
}

// A duplicate enum value whose earlier occurrence is reserved is refused even
// when the later occurrence is valid (last-one-wins would hide it), as is the
// reverse order. The raw wire is scanned by descriptor, not the decoded
// message alone.
func TestAPI_ReservedBinaryDuplicateEnumIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		// Exact repro: FireScheduleRequest.overlap (field 3) = 5 then 1.
		{"overlap reserved then allowed", []byte{0x18, 0x05, 0x18, 0x01}},
		{"overlap allowed then reserved", []byte{0x18, 0x01, 0x18, 0x05}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refused := mustReserved(t, (protoCodec{}).Unmarshal(tc.wire, &orkstackv1.FireScheduleRequest{}))
			checkRefusalText(t, refused)
			want := `the enum value 5 was removed from "orkstack.v1.OverlapPolicy"; this release does not accept it`
			if refused.Error() != want {
				t.Errorf("refusal = %q; want %q", refused.Error(), want)
			}
		})
	}

	// Through the Connect handler the refusal is INVALID_ARGUMENT and counted
	// exactly once by request message name, with no procedure.
	reader := sdkmetric.NewManualReader()
	metrics, err := telemetry.NewRPCMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	server := httptest.NewServer(NewMux(svc, MuxOptions{RPCMetrics: metrics}))
	t.Cleanup(server.Close)
	request, err := http.NewRequest(http.MethodPost,
		server.URL+"/orkstack.v1.ScheduleService/FireSchedule",
		bytes.NewReader([]byte{0x18, 0x05, 0x18, 0x01}))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/proto")
	request.Header.Set("Connect-Protocol-Version", "1")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400\nbody: %s", response.StatusCode, body)
	}
	if !strings.Contains(string(body), "invalid_argument") ||
		!strings.Contains(string(body), "OverlapPolicy") {
		t.Errorf("body = %s; want invalid_argument naming OverlapPolicy", body)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var count uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != telemetry.RequestRefusedReservedMetric {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				count += uint64(dp.Value)
				if v, ok := dp.Attributes.Value(telemetry.AttrMessage); !ok || v.AsString() != "orkstack.v1.FireScheduleRequest" {
					t.Errorf("refusal metric message = %v, %v; want FireScheduleRequest", v, ok)
				}
			}
		}
	}
	if count != 1 {
		t.Fatalf("%s counted %d times, want once", telemetry.RequestRefusedReservedMetric, count)
	}

	f := newReservedFixture(t)
	mapEntry := func(value uint64) []byte {
		entry := appendWireBytes(nil, 1, []byte("a"))
		return appendWireVarint(entry, 2, value)
	}
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"top level reserved then allowed", appendWireVarint(appendWireVarint(nil, 7, 2), 7, 1)},
		{"top level allowed then reserved", appendWireVarint(appendWireVarint(nil, 7, 1), 7, 2)},
		{"nested child reserved then allowed", appendWireBytes(nil, 1,
			appendWireVarint(appendWireVarint(nil, 2, 2), 2, 1))},
		{"nested child allowed then reserved", appendWireBytes(nil, 1,
			appendWireVarint(appendWireVarint(nil, 2, 1), 2, 2))},
		{"merged child occurrences", appendWireBytes(
			appendWireBytes(nil, 1, appendWireVarint(nil, 2, 2)),
			1, appendWireVarint(nil, 2, 1))},
		{"oneof member overwritten by valid member", appendWireVarint(appendWireVarint(nil, 12, 2), 13, 1)},
		{"oneof valid member overwritten by reserved", appendWireVarint(appendWireVarint(nil, 12, 1), 13, 2)},
		{"oneof same member overwritten", appendWireVarint(appendWireVarint(nil, 12, 2), 12, 1)},
		{"map entry reserved then allowed", appendWireBytes(
			appendWireBytes(nil, 9, mapEntry(2)), 9, mapEntry(1))},
		{"map entry allowed then reserved", appendWireBytes(
			appendWireBytes(nil, 9, mapEntry(1)), 9, mapEntry(2))},
		{"repeated enum reserved", appendWireVarint(appendWireVarint(nil, 8, 1), 8, 2)},
		{"packed repeated enum reserved", appendWireBytes(nil, 8, []byte{2, 1})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refused := mustReserved(t, (protoCodec{}).Unmarshal(tc.wire, f.newMessage(f.root)))
			checkRefusalText(t, refused)
			if !strings.Contains(refused.Error(), "the enum value 2") ||
				!strings.Contains(refused.Error(), "orkstack.api.test.OldMode") {
				t.Errorf("refusal = %q; want enum value 2 of OldMode", refused.Error())
			}
		})
	}
}

// The fixture's reserved ranges pin both descriptor endpoints: an enum
// reserved range is inclusive at its upper end (7 is reserved, 8 is not),
// while a message field reserved range is end-exclusive (30 is reserved, 31
// is not).
func TestAPI_ReservedRangeEndpoints(t *testing.T) {
	f := newReservedFixture(t)
	refused := mustReserved(t, unmarshalFixtureJSON(f, `{"state":7}`))
	checkRefusalText(t, refused)
	if !strings.Contains(refused.Error(), "the enum value 7") ||
		!strings.Contains(refused.Error(), "orkstack.api.test.OldMode") {
		t.Errorf("JSON enum 7 refusal = %q; want enum value 7 of OldMode", refused.Error())
	}
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"state":8}`), f.newMessage(f.root)); err != nil {
		t.Fatalf("JSON enum 8, above the reserved end 7: %v", err)
	}

	refused = mustReserved(t, (protoCodec{}).Unmarshal(appendWireVarint(nil, 7, 7), f.newMessage(f.root)))
	checkRefusalText(t, refused)
	if !strings.Contains(refused.Error(), "the enum value 7") ||
		!strings.Contains(refused.Error(), "orkstack.api.test.OldMode") {
		t.Errorf("binary enum 7 refusal = %q; want enum value 7 of OldMode", refused.Error())
	}
	if err := (protoCodec{}).Unmarshal(appendWireVarint(nil, 7, 8), f.newMessage(f.root)); err != nil {
		t.Fatalf("binary enum 8, above the reserved end 7: %v", err)
	}

	refused = mustReserved(t, (protoCodec{}).Unmarshal(appendWireVarint(nil, 30, 1), f.newMessage(f.root)))
	checkRefusalText(t, refused)
	if !strings.Contains(refused.Error(), "field 30") ||
		!strings.Contains(refused.Error(), "orkstack.api.test.Fixture") {
		t.Errorf("binary field 30 refusal = %q; want field 30 of Fixture", refused.Error())
	}
	if err := (protoCodec{}).Unmarshal(appendWireVarint(nil, 31, 1), f.newMessage(f.root)); err != nil {
		t.Fatalf("binary unknown field 31, at/reserved-range end-exclusive boundary: %v", err)
	}
}

func TestAPI_UnknownUnreservedFieldIsStillDropped(t *testing.T) {
	// JSON: an unknown key not reserved is discarded as before; an unknown
	// enum name that is not reserved is discarded too.
	run := &orkstackv1.Run{}
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"id":"ork-1","aFieldFromTheNextRelease":1}`), run); err != nil {
		t.Fatalf("unknown JSON field refused: %v", err)
	}
	if run.GetId() != "ork-1" {
		t.Errorf("id = %q, want ork-1", run.GetId())
	}
	event := &orkstackv1.Event{}
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"runId":"ork-1","pauseTransition":"A_VALUE_FROM_THE_NEXT_RELEASE"}`), event); err != nil {
		t.Fatalf("unknown unreserved enum name refused: %v", err)
	}
	// Binary: an unknown field number not reserved is accepted (left in the
	// unknown bytes by proto.Unmarshal, ignored by handlers).
	wire := appendWireBytes(nil, 1, []byte("ork-1"))
	wire = appendWireVarint(wire, 99, 1)
	got := &orkstackv1.Event{}
	if err := (protoCodec{}).Unmarshal(wire, got); err != nil {
		t.Fatalf("unknown unreserved binary field refused: %v", err)
	}
	if got.GetRunId() != "ork-1" {
		t.Errorf("run id = %q, want ork-1", got.GetRunId())
	}
	// A reserved-looking number from another message is unreserved here.
	if err := (protoCodec{}).Unmarshal(appendWireVarint(nil, 14, 1), &orkstackv1.Run{}); err != nil {
		t.Fatalf("Run refused unreserved field 14: %v", err)
	}
}

func TestAPI_StructMapAndAnyContentsAreNeverWalked(t *testing.T) {
	// JSON Struct: a user object key equal to a reserved name is data.
	f := newReservedFixture(t)
	msg := f.newMessage(f.root)
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"data":{"from_seq":1,"fromSeq":2,"plugin":{"from_seq":3}}}`), msg); err != nil {
		t.Fatalf("user key in a Struct was refused: %v", err)
	}
	// JSON Any: protojson expands a known Any type itself; the walk must not
	// apply the inner message's reserved names to it.
	msg = f.newMessage(f.root)
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"anyPayload":{"@type":"type.googleapis.com/orkstack.v1.Run","pause_slot_kept":true}}`), msg); err != nil {
		t.Fatalf("reserved field inside JSON Any was refused by the walk: %v", err)
	}
	// Existing shipped Struct field: EventSource.with carries user data.
	source := &orkstackv1.EventSource{}
	if err := UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true},
		[]byte(`{"name":"orders","with":{"from_seq":1,"wake_at":true}}`), source); err != nil {
		t.Fatalf("EventSource.with user key was refused: %v", err)
	}

	// Binary Any: with an empty resolver the inner Run is never expanded, so
	// its reserved field 34 is not seen.
	innerRun := appendWireVarint(nil, 34, 1)
	anyMsg := &anypb.Any{TypeUrl: "type.googleapis.com/orkstack.v1.Run", Value: innerRun}
	root := f.newMessage(f.root)
	root.Set(f.root.Fields().ByName("any_payload"), protoreflect.ValueOfMessage(anyMsg.ProtoReflect()))
	wire, err := proto.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := (protoCodec{}).Unmarshal(wire, f.newMessage(f.root)); err != nil {
		t.Fatalf("binary Any payload was expanded and refused: %v", err)
	}
	// Sanity check: the same inner bytes outside Any are refused.
	if err := (protoCodec{}).Unmarshal(innerRun, &orkstackv1.Run{}); err == nil {
		t.Fatal("control: Run with reserved field 34 was accepted")
	}
	// Binary Struct: a user key equal to a reserved name is data.
	data, err := structpb.NewStruct(map[string]any{"from_seq": 1, "plugin": "OLD_MODE_CHANGED"})
	if err != nil {
		t.Fatal(err)
	}
	root = f.newMessage(f.root)
	root.Set(f.root.Fields().ByName("data"), protoreflect.ValueOfMessage(data.ProtoReflect()))
	wire, err = proto.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := (protoCodec{}).Unmarshal(wire, f.newMessage(f.root)); err != nil {
		t.Fatalf("binary Struct user key was refused: %v", err)
	}
}

func TestAPI_RefusalTextIsBounded(t *testing.T) {
	// Build a descriptor whose reserved names are attacker-hostile: over the
	// 200-byte cap, holding a newline, a NUL and a C1 control byte.
	huge := strings.Repeat("a", 260) + "\n\x00\u0085" + strings.Repeat("b", 40)
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("hostile_reserved.proto"),
		Package: proto.String("orkstack.api.test"),
		Syntax:  proto.String("proto3"),
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name:         proto.String("OddMode"),
			Value:        []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("ODD_MODE_UNSPECIFIED"), Number: proto.Int32(0)}},
			ReservedName: []string{huge},
		}},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Odd"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("state"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(),
				TypeName: proto.String(".orkstack.api.test.OddMode"),
				JsonName: proto.String("state"),
			}},
			ReservedName: []string{huge},
		}},
	}
	file, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("build hostile fixture: %v", err)
	}
	md := file.Messages().ByName("Odd")
	checkText := func(t *testing.T, text string) {
		t.Helper()
		if len(text) > 2048 {
			t.Errorf("refusal is %d bytes, want <= 2048: %q", len(text), text)
		}
		for _, r := range text {
			if r < 0x20 || (r >= 0x7f && r <= 0x9f) || unicode.IsControl(r) {
				t.Errorf("refusal holds control rune %U: %q", r, text)
			}
		}
		if strings.ContainsAny(text, "\r\n") || strings.HasPrefix(text, " ") || !strings.HasPrefix(text, "the ") {
			t.Errorf("refusal cannot begin a rendered line safely: %q", text)
		}
		if !strings.HasSuffix(text, "this release does not accept it") {
			t.Errorf("refusal = %q; want the fixed sentence", text)
		}
	}

	quotedKey, err := stablejson.Marshal(huge)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(fmt.Sprintf(`{%s:1}`, quotedKey))
	refused := mustReserved(t, UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, body, dynamicpb.NewMessage(md)))
	checkText(t, refused.Error())
	if strings.Contains(refused.Error(), strings.Repeat("a", 210)) {
		t.Errorf("refusal echoed the whole reserved name: %d bytes", len(refused.Error()))
	}

	quotedValue, err := stablejson.Marshal(huge)
	if err != nil {
		t.Fatal(err)
	}
	enumBody := []byte(fmt.Sprintf(`{"state":%s}`, quotedValue))
	refused = mustReserved(t, UnmarshalJSONOptions(protojson.UnmarshalOptions{DiscardUnknown: true}, enumBody, dynamicpb.NewMessage(md)))
	checkText(t, refused.Error())

	// A binary number list is capped at eight and names how many it left out.
	f := newReservedFixture(t)
	var many []byte
	for number := 20; number <= 30; number++ {
		many = appendWireVarint(many, number, 1)
	}
	refused = mustReserved(t, (protoCodec{}).Unmarshal(many, f.newMessage(f.root)))
	checkText(t, refused.Error())
	if !strings.Contains(refused.Error(), "and 3 more") {
		t.Errorf("capped list refusal = %q; want \"and 3 more\"", refused.Error())
	}
}
