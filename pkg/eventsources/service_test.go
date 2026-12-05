package eventsources

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func packed(t *testing.T, iface *orkstackv1.ServiceInterface) string {
	t.Helper()
	b, err := protojson.Marshal(iface)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func sourceLabels(t *testing.T, iface *orkstackv1.ServiceInterface) map[string]string {
	labels := map[string]string{ContractLabel: "1", ProfileLabel: "event-source/1"}
	if iface != nil {
		labels[InterfaceLabel] = packed(t, iface)
	}
	return labels
}

func TestReadServiceLabels(t *testing.T) {
	iface := &orkstackv1.ServiceInterface{SchemaVersion: 1, Profile: ProfileEventSource,
		With: map[string]*orkstackv1.FieldSchema{"stream": {Type: "string", Required: true}}}
	tests := []struct {
		name   string
		labels map[string]string
		reason string
		detail string
	}{
		{"declared", sourceLabels(t, iface), "", ""},
		{"no interface", sourceLabels(t, nil), "", ""},
		{"several versions", map[string]string{ContractLabel: "2, 1", ProfileLabel: "event-source/1,3"}, "", ""},
		{"no labels at all", map[string]string{}, ReasonImageUnsupported, ReasonServiceContractUnknown},
		{"another contract", map[string]string{ContractLabel: "2", ProfileLabel: "event-source/1"}, ReasonImageUnsupported, ReasonServiceContractUnknown},
		{"another profile", map[string]string{ContractLabel: "1", ProfileLabel: "provider/1"}, ReasonImageUnsupported, ReasonServiceProfileUnknown},
		{"another profile version", map[string]string{ContractLabel: "1", ProfileLabel: "event-source/2"}, ReasonImageUnsupported, ReasonServiceProfileUnknown},
		{"an interface that does not parse", map[string]string{ContractLabel: "1", ProfileLabel: "event-source/1", InterfaceLabel: "{"}, ReasonImageUnsupported, "interface"},
		{"an interface of another profile", map[string]string{ContractLabel: "1", ProfileLabel: "event-source/1",
			InterfaceLabel: packed(t, &orkstackv1.ServiceInterface{SchemaVersion: 1, Profile: "provider"})}, ReasonImageUnsupported, "profile"},
		{"at-least-once without dead letters", map[string]string{ContractLabel: "1", ProfileLabel: "event-source/1",
			InterfaceLabel: packed(t, &orkstackv1.ServiceInterface{SchemaVersion: 1, Profile: ProfileEventSource,
				EventSource: &orkstackv1.EventSourceDeclaration{DeadLetter: ptr(false)}})}, ReasonImageUnsupported, "dead_letter"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ReadServiceLabels(tt.labels)
			if tt.reason == "" {
				if err != nil {
					t.Fatalf("ReadServiceLabels = %v", err)
				}
				return
			}
			var e *Error
			if !errors.As(err, &e) || e.Reason != tt.reason || !strings.Contains(e.Message, tt.detail) {
				t.Fatalf("ReadServiceLabels = %v, want %s naming %q", err, tt.reason, tt.detail)
			}
		})
	}
}

func TestCheckImage(t *testing.T) {
	iface := &orkstackv1.ServiceInterface{SchemaVersion: 1, Profile: ProfileEventSource,
		With: map[string]*orkstackv1.FieldSchema{
			"stream":  {Type: "string", Required: true},
			"servers": {Type: "array"},
			"tls":     {Type: "boolean|object"},
		},
		EventSource: &orkstackv1.EventSourceDeclaration{MaxConcurrency: 4}}
	image, err := ReadServiceLabels(sourceLabels(t, iface))
	if err != nil {
		t.Fatal(err)
	}
	with := func(m map[string]any) *structpb.Struct {
		s, err := structpb.NewStruct(m)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	tests := []struct {
		name   string
		src    *orkstackv1.EventSource
		reason string
		field  string
	}{
		{"fits", &orkstackv1.EventSource{With: with(map[string]any{"stream": "S", "tls": true}), Concurrency: 4}, "", ""},
		{"required missing", &orkstackv1.EventSource{With: with(map[string]any{})}, ReasonConfigInvalid, "with.stream"},
		{"undeclared key", &orkstackv1.EventSource{With: with(map[string]any{"stream": "S", "strem": 1})}, ReasonConfigInvalid, "with.strem"},
		{"wrong type", &orkstackv1.EventSource{With: with(map[string]any{"stream": 1})}, ReasonConfigInvalid, "with.stream"},
		{"over the image's lanes", &orkstackv1.EventSource{With: with(map[string]any{"stream": "S"}), Concurrency: 5}, ReasonConfigInvalid, "concurrency"},
		{"another class", &orkstackv1.EventSource{With: with(map[string]any{"stream": "S"}),
			Delivery: orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE}, ReasonDeliveryMismatch, "delivery"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckImage(image, tt.src)
			if tt.reason == "" {
				if err != nil {
					t.Fatalf("CheckImage = %v", err)
				}
				return
			}
			var e *Error
			if !errors.As(err, &e) || e.Reason != tt.reason || e.Field != tt.field {
				t.Fatalf("CheckImage = %v, want %s at %s", err, tt.reason, tt.field)
			}
		})
	}

	// An image that declares no interface takes any with: and runs one lane.
	bare, err := ReadServiceLabels(sourceLabels(t, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckImage(bare, &orkstackv1.EventSource{With: with(map[string]any{"anything": 1})}); err != nil {
		t.Fatalf("no interface: %v", err)
	}
	if err := CheckImage(bare, &orkstackv1.EventSource{Concurrency: 2}); err == nil {
		t.Fatal("an image that declares no maximum serves one lane")
	}
}

func TestFirstPartyNames(t *testing.T) {
	for _, name := range []string{"nats-jetstream", "nats", "sqs"} {
		if !IsFirstPartyName(name) {
			t.Errorf("%s is a first-party name", name)
		}
	}
	for _, ref := range []string{"ghcr.io/acme/nats", "nats:2", "docker.io/library/sqs"} {
		if IsFirstPartyName(ref) {
			t.Errorf("%s is a reference", ref)
		}
	}
	want := map[string]string{
		"nats":           "ghcr.io/orkstack/source-nats:" + BuiltinSourceTag,
		"nats-jetstream": "ghcr.io/orkstack/source-nats:" + BuiltinSourceTag,
		"sqs":            "ghcr.io/orkstack/source-sqs:" + BuiltinSourceTag,
	}
	if got := BuiltinSourceImages(); !reflect.DeepEqual(got, want) {
		t.Errorf("BuiltinSourceImages() = %v, want %v", got, want)
	}
	if got := FirstPartyNames(); !reflect.DeepEqual(got, []string{"nats", "nats-jetstream", "sqs"}) {
		t.Errorf("FirstPartyNames() = %v", got)
	}
	images := BuiltinSourceImages()
	images["nats"] = "changed"
	if BuiltinSourceImages()["nats"] == "changed" {
		t.Error("BuiltinSourceImages hands out its own map")
	}
}

// TestReadProfileLabels: the family's label reader, for any profile the
// release hosts. A provider image reads as provider/1, not as a source; an
// image with only revision 12's provider label carries no contract label.
func TestReadProfileLabels(t *testing.T) {
	tests := []struct {
		name     string
		labels   map[string]string
		profile  string
		reason   string
		profiles []int32
	}{
		{"a provider image", map[string]string{ContractLabel: "1", ProfileLabel: "provider/1"}, ProfileProvider, "", []int32{1}},
		{"a provider image with an interface", map[string]string{ContractLabel: "1", ProfileLabel: "provider/1", InterfaceLabel: "{}"}, ProfileProvider, "", []int32{1}},
		{"a source image read as a provider", map[string]string{ContractLabel: "1", ProfileLabel: "event-source/1"}, ProfileProvider, ReasonServiceProfileUnknown, nil},
		{"a provider image read as a source", map[string]string{ContractLabel: "1", ProfileLabel: "provider/1"}, ProfileEventSource, ReasonServiceProfileUnknown, nil},
		{"only the withdrawn org.orkstack.provider.contract label (revision 12)", map[string]string{"org.orkstack.provider.contract": "1"}, ProfileProvider, ReasonServiceContractUnknown, nil},
		{"a provider version this release does not host", map[string]string{ContractLabel: "1", ProfileLabel: "provider/2"}, ProfileProvider, ReasonServiceProfileUnknown, nil},
		{"an unknown profile name", map[string]string{ContractLabel: "1", ProfileLabel: "provider/1"}, "telemetry", ReasonServiceProfileUnknown, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReadProfileLabels(tt.labels, tt.profile)
			if tt.reason == "" {
				if err != nil {
					t.Fatalf("ReadProfileLabels = %v", err)
				}
				if !slices.Equal(got.Profiles, tt.profiles) || !slices.Equal(got.Contracts, []int32{1}) {
					t.Fatalf("versions = %+v", got)
				}
				if _, present := tt.labels[InterfaceLabel]; present != got.HasInterface {
					t.Fatalf("HasInterface = %v", got.HasInterface)
				}
				return
			}
			var e *Error
			if !errors.As(err, &e) || e.Reason != tt.reason {
				t.Fatalf("ReadProfileLabels = %v, want %s", err, tt.reason)
			}
		})
	}
}

// TestReadServiceLabels_RefusalTextUnchanged pins the exact text of a
// source image's refusals, as the reader wrote them before it served every
// profile: the family's reader must not change a source's words.
func TestReadServiceLabels_RefusalTextUnchanged(t *testing.T) {
	tests := []struct {
		labels map[string]string
		want   string
	}{
		{map[string]string{}, "SERVICE_CONTRACT_UNSUPPORTED: the image's org.orkstack.service.contract label is missing or unreadable"},
		{map[string]string{ContractLabel: "2", ProfileLabel: "event-source/1"}, "SERVICE_CONTRACT_UNSUPPORTED: the image implements Orker Service Contract 2; this release hosts 1"},
		{map[string]string{ContractLabel: "1", ProfileLabel: "provider/1"}, `SERVICE_PROFILE_UNSUPPORTED: the image's org.orkstack.service.profile label says "provider/1"; a source image implements event-source/1`},
		{map[string]string{ContractLabel: "1", ProfileLabel: "event-source/2"}, "SERVICE_PROFILE_UNSUPPORTED: the image implements event-source 2; this release hosts 1"},
	}
	for _, tt := range tests {
		_, err := ReadServiceLabels(tt.labels)
		var e *Error
		if !errors.As(err, &e) || e.Reason != ReasonImageUnsupported || e.Field != "uses" || e.Message != tt.want {
			t.Errorf("ReadServiceLabels(%v) = %#v\nwant message %q", tt.labels, err, tt.want)
		}
	}
}
