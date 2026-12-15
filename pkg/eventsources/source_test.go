package eventsources

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

var limits = Limits{
	MaxMessageBytes: 1 << 20, MaxInputBytes: 16 << 10, MaxRate: 100, NamespaceRate: 200,
	MaxSources: 200, MaxPerNamespace: 20, MaxInstances: 4, NamespaceInstances: 20,
}

func validSource() *orkstackv1.EventSource {
	return &orkstackv1.EventSource{
		Namespace:   "payments",
		Name:        "order_created",
		OrkflowName: "handle_order",
		Uses:        "ghcr.io/acme/source@sha256:" + strings.Repeat("a", 64),
		Format:      orkstackv1.MessageFormat_MESSAGE_FORMAT_JSON,
		Match:       []*orkstackv1.MatchRule{{Pointer: "/status", Equals: structpb.NewStringValue("PAID")}},
		Map:         map[string]*orkstackv1.MapRule{"order_id": {Pointer: "/id"}},
	}
}

func TestSource_Validate(t *testing.T) {
	tests := []struct {
		name  string
		edit  func(*orkstackv1.EventSource)
		field string
	}{
		{"valid", func(*orkstackv1.EventSource) {}, ""},
		{"no name", func(s *orkstackv1.EventSource) { s.Name = "" }, "name"},
		{"bad name", func(s *orkstackv1.EventSource) { s.Name = "Order" }, "name"},
		{"bad namespace", func(s *orkstackv1.EventSource) { s.Namespace = "Default" }, "namespace"},
		{"namespace with space", func(s *orkstackv1.EventSource) { s.Namespace = "a " }, "namespace"},
		{"pool with a hyphen", func(s *orkstackv1.EventSource) { s.Pool = "build-x" }, "pool"},
		{"pool in the reserved suffix", func(s *orkstackv1.EventSource) { s.Pool = "x__internal_session_creation" }, "pool"},
		{"no orkflow", func(s *orkstackv1.EventSource) { s.OrkflowName = "" }, "orkflow"},
		{"another namespace's orkflow", func(s *orkstackv1.EventSource) { s.OrkflowName = "other/flow" }, "orkflow"},
		{"no uses", func(s *orkstackv1.EventSource) { s.Uses = "" }, "uses"},
		{"instances over", func(s *orkstackv1.EventSource) { s.Instances = 5 }, "instances"},
		{"instances negative", func(s *orkstackv1.EventSource) { s.Instances = -1 }, "instances"},
		{"concurrency over", func(s *orkstackv1.EventSource) { s.Concurrency = 65 }, "concurrency"},
		{"rate over", func(s *orkstackv1.EventSource) { s.Rate = 101 }, "rate"},
		{"max bytes over the deployment", func(s *orkstackv1.EventSource) { s.MaxBytes = 2 << 20 }, "max_bytes"},
		{"negative breaker", func(s *orkstackv1.EventSource) { s.RejectBreaker = proto.Int32(-1) }, "reject_breaker"},
		{"description over", func(s *orkstackv1.EventSource) { s.Description = strings.Repeat("d", 257) }, "description"},
		{"test with two selectors", func(s *orkstackv1.EventSource) { s.Match[0].Attribute = "x" }, "match[0]"},
		{"test with two tests", func(s *orkstackv1.EventSource) { s.Match[0].Exists = proto.Bool(true) }, "match[0]"},
		{"test with no test", func(s *orkstackv1.EventSource) { s.Match[0].Equals = nil }, "match[0]"},
		{"pointer on bytes", func(s *orkstackv1.EventSource) {
			s.Format = orkstackv1.MessageFormat_MESSAGE_FORMAT_BYTES
			s.Map = nil
		}, "match[0]"},
		{"field id is no test", func(s *orkstackv1.EventSource) {
			s.Match[0] = &orkstackv1.MatchRule{Field: orkstackv1.MessageField_MESSAGE_FIELD_ID, Exists: proto.Bool(true)}
		}, "match[0]"},
		{"literal not a scalar", func(s *orkstackv1.EventSource) {
			s.Match[0].Equals = structpb.NewListValue(&structpb.ListValue{})
		}, "match[0]"},
		{"literal too long", func(s *orkstackv1.EventSource) {
			s.Match[0].Equals = structpb.NewStringValue(strings.Repeat("x", 257))
		}, "match[0]"},
		// A source's identities, credentials and grant secrets are held to a
		// task's rules (provider's shared copy).
		{"an identity", func(s *orkstackv1.EventSource) {
			s.Identities = []*orkstackv1.IdentityRef{{Name: "bus", Audience: "https://bus.example"}}
		}, ""},
		{"an identity with no name", func(s *orkstackv1.EventSource) {
			s.Identities = []*orkstackv1.IdentityRef{{Audience: "https://bus.example"}}
		}, "identities[0].name"},
		{"an identity twice", func(s *orkstackv1.EventSource) {
			s.Identities = []*orkstackv1.IdentityRef{{Name: "bus", Audience: "a"}, {Name: "bus", Audience: "b"}}
		}, "identities[1].name"},
		{"an identity's life too short", func(s *orkstackv1.EventSource) {
			s.Identities = []*orkstackv1.IdentityRef{{Name: "bus", Audience: "a", TtlSeconds: 60}}
		}, "identities[0].ttl_seconds"},
		{"nine identities", func(s *orkstackv1.EventSource) {
			for i := range 9 {
				s.Identities = append(s.Identities, &orkstackv1.IdentityRef{Name: fmt.Sprintf("i%d", i), Audience: "a"})
			}
		}, "identities"},
		{"a credential", func(s *orkstackv1.EventSource) {
			s.Credentials = []*orkstackv1.CredentialRef{{Name: "db", Grant: "g"}}
		}, ""},
		{"a credential with no grant", func(s *orkstackv1.EventSource) {
			s.Credentials = []*orkstackv1.CredentialRef{{Name: "db"}}
		}, "credentials[0].grant"},
		{"a credential's params with no path", func(s *orkstackv1.EventSource) {
			s.Credentials = []*orkstackv1.CredentialRef{{Name: "db", Grant: "g", Params: map[string]string{"ttl": "1h"}}}
		}, "credentials[0].params"},
		{"a secret with a grant", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "c", Source: "vault:x", Grant: "g"}}
		}, ""},
		{"a grant on the Orker's own source", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "c", Source: "env:X", Grant: "g"}}
		}, "secrets[0].grant"},
		{"a provider's source with no grant", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "c", Source: "vault:x"}}
		}, "secrets[0].grant"},
		{"a ciphertext that is not base64", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "c", Source: "vault:x", Grant: "g", Ciphertext: "not base64!"}}
		}, "secrets[0].ciphertext"},
		{"secret with a bad name", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "a b", Source: "env:X"}}
		}, "secrets[0]"},
		{"secret named as a directory", func(s *orkstackv1.EventSource) {
			s.Secrets = []*orkstackv1.SecretRef{{Name: "..", Source: "env:X"}}
		}, "secrets[0]"},
		{"env with a bad name", func(s *orkstackv1.EventSource) { s.Env = map[string]string{"1X": "y"} }, "env"},
		{"bad delivery", func(s *orkstackv1.EventSource) { s.Delivery = 9 }, "delivery"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := validSource()
			tt.edit(src)
			err := Validate(src, limits)
			if tt.field == "" {
				if err != nil {
					t.Fatalf("Validate = %v", err)
				}
				return
			}
			var e *Error
			if !errors.As(err, &e) || e.Field != tt.field {
				t.Fatalf("Validate = %v, want a refusal at %s", err, tt.field)
			}
		})
	}
}

func TestSource_DocumentBounds(t *testing.T) {
	tests := []struct {
		name string
		edit func(*orkstackv1.EventSource)
	}{
		{"seventeen tests", func(s *orkstackv1.EventSource) {
			for len(s.Match) < 17 {
				s.Match = append(s.Match, &orkstackv1.MatchRule{Attribute: "a", Exists: proto.Bool(true)})
			}
		}},
		{"in over 32", func(s *orkstackv1.EventSource) {
			for i := 0; i < 33; i++ {
				s.Match[0].In = append(s.Match[0].In, structpb.NewNumberValue(float64(i)))
			}
			s.Match[0].Equals = nil
		}},
		{"65 maps", func(s *orkstackv1.EventSource) {
			for i := 0; len(s.Map) < 65; i++ {
				s.Map["i"+strings.Repeat("x", i)] = &orkstackv1.MapRule{Attribute: "a"}
			}
		}},
		{"with over 32 KiB", func(s *orkstackv1.EventSource) {
			s.With, _ = structpb.NewStruct(map[string]any{"k": strings.Repeat("v", 33<<10)})
		}},
		{"input over the bound", func(s *orkstackv1.EventSource) {
			data, _ := structpb.NewStruct(map[string]any{"k": strings.Repeat("v", 17<<10)})
			s.Input = &orkstackv1.Payload{Data: data}
		}},
		{"nine secrets", func(s *orkstackv1.EventSource) {
			for i := 0; i < 9; i++ {
				s.Secrets = append(s.Secrets, &orkstackv1.SecretRef{Name: "s" + strings.Repeat("x", i), Source: "env:X"})
			}
		}},
		{"document over 64 KiB", func(s *orkstackv1.EventSource) {
			s.Env = map[string]string{}
			for i := 0; i < 70; i++ {
				s.Env["K"+strings.Repeat("X", i)] = strings.Repeat("v", 1000)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := validSource()
			tt.edit(src)
			if err := Validate(src, limits); err == nil {
				t.Fatal("want a refusal over a bound")
			}
		})
	}
}

func TestApplyChange_RefusesImmutableFields(t *testing.T) {
	stored := validSource()
	stored.Id = "evs-0123456789abcdef"
	for _, tt := range []struct {
		name string
		edit func(*orkstackv1.EventSource)
		ok   bool
	}{
		{"description", func(s *orkstackv1.EventSource) { s.Description = "x" }, true},
		{"uses", func(s *orkstackv1.EventSource) { s.Uses = "other" }, true},
		{"name", func(s *orkstackv1.EventSource) { s.Name = "other" }, false},
		{"orkflow", func(s *orkstackv1.EventSource) { s.OrkflowName = "other" }, false},
	} {
		next := proto.Clone(stored).(*orkstackv1.EventSource)
		tt.edit(next)
		err := CheckImmutable(stored, next)
		if (err == nil) != tt.ok {
			t.Errorf("%s: CheckImmutable = %v", tt.name, err)
		}
	}
}

func TestChange_ServiceOrJudging(t *testing.T) {
	fields := (&orkstackv1.EventSource{}).ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		name := string(fields.Get(i).Name())
		if _, ok := fieldClass[name]; !ok {
			t.Errorf("field %s has no class: say whether a change to it is service, judging, neither, fixed or output", name)
		}
	}
	base := validSource()
	for _, tt := range []struct {
		edit             func(*orkstackv1.EventSource)
		service, judging bool
	}{
		{func(s *orkstackv1.EventSource) { s.Uses = "x" }, true, false},
		{func(s *orkstackv1.EventSource) { s.Pool = "p" }, true, false},
		{func(s *orkstackv1.EventSource) { s.Concurrency = 2 }, true, false},
		{func(s *orkstackv1.EventSource) { s.Env = map[string]string{"A": "b"} }, true, false},
		{func(s *orkstackv1.EventSource) { s.OrkflowVersion = "2" }, false, true},
		{func(s *orkstackv1.EventSource) { s.Rate = 5 }, false, true},
		{func(s *orkstackv1.EventSource) { s.Match = nil }, false, true},
		{func(s *orkstackv1.EventSource) { s.Description = "d" }, false, false},
		{func(s *orkstackv1.EventSource) { s.Instances = 3 }, false, false},
		{func(s *orkstackv1.EventSource) { s.Delivery = orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_LEAST_ONCE }, false, false},
		{func(s *orkstackv1.EventSource) { s.Rate = 10 }, false, false},
	} {
		next := proto.Clone(base).(*orkstackv1.EventSource)
		tt.edit(next)
		service, judging := Classify(base, next)
		if service != tt.service || judging != tt.judging {
			t.Errorf("change %+v: service=%v judging=%v, want %v %v", next, service, judging, tt.service, tt.judging)
		}
	}
}

func TestChangesWhatItSubmits(t *testing.T) {
	base := validSource()
	for _, tt := range []struct {
		edit func(*orkstackv1.EventSource)
		want bool
	}{
		{func(s *orkstackv1.EventSource) { s.OrkflowVersion = "2" }, true},
		{func(s *orkstackv1.EventSource) { s.Map = nil }, true},
		{func(s *orkstackv1.EventSource) { s.Uses = "x" }, false},
		{func(s *orkstackv1.EventSource) { s.With, _ = structpb.NewStruct(map[string]any{"a": 1}) }, false},
		{func(s *orkstackv1.EventSource) { s.Rate = 3 }, false},
	} {
		next := proto.Clone(base).(*orkstackv1.EventSource)
		tt.edit(next)
		if got := ChangesWhatItSubmits(base, next); got != tt.want {
			t.Errorf("%+v: %v, want %v", next, got, tt.want)
		}
	}
}

func TestSums_RateAndInstances(t *testing.T) {
	src := func(name string, instances, rate int32) *orkstackv1.EventSource {
		return &orkstackv1.EventSource{Name: name, Instances: instances, Rate: rate}
	}
	ns := []*orkstackv1.EventSource{src("a", 4, 20), src("b", 4, 0)}
	if err := CheckQuotas(ns, 2, src("c", 1, 10), limits); err != nil {
		t.Fatalf("within every sum: %v", err)
	}
	// 4×20 + 4×10 + 1×1 = 121 > 120
	err := CheckQuotas(ns, 2, src("c", 1, 1), Limits{MaxRate: 100, NamespaceRate: 120, MaxSources: 200, MaxPerNamespace: 20, MaxInstances: 4, NamespaceInstances: 20})
	var e *Error
	if !errors.As(err, &e) || e.Reason != ReasonLimit || !strings.Contains(e.Message, "121") {
		t.Fatalf("rate sum: %v", err)
	}
	if err := CheckQuotas(ns, 2, src("c", 4, 1), Limits{MaxRate: 100, NamespaceRate: 1000, MaxSources: 200, MaxPerNamespace: 20, MaxInstances: 4, NamespaceInstances: 11}); err == nil {
		t.Fatal("instance sum 12 over 11 must be refused")
	}
	if err := CheckQuotas(ns, 2, src("c", 1, 1), Limits{MaxRate: 100, NamespaceRate: 1000, MaxSources: 200, MaxPerNamespace: 2, MaxInstances: 4, NamespaceInstances: 20}); err == nil {
		t.Fatal("a third source over max_per_namespace 2 must be refused")
	}
	if err := CheckQuotas(ns, 200, src("c", 1, 1), limits); err == nil {
		t.Fatal("a source over max_sources must be refused")
	}
	// An update replaces itself in the sums: the namespace's list holds it.
	if err := CheckQuotas(append(ns, src("c", 1, 1)), 3, src("c", 2, 1), limits); err != nil {
		t.Fatalf("an update counts itself once: %v", err)
	}
}

func TestMemory_CoversAMessageInHand(t *testing.T) {
	const mib = 1 << 20
	// 2 × 4 lanes × 1 MiB + 32 MiB = 40 MiB.
	if err := CheckMemory(40*mib, 4, 1*mib); err != nil {
		t.Fatalf("exactly enough: %v", err)
	}
	err := CheckMemory(40*mib-1, 4, 1*mib)
	var e *Error
	if !errors.As(err, &e) || e.Field != "resources.memory" || !strings.Contains(e.Message, "2 × 4 × 1048576 + 33554432") {
		t.Fatalf("CheckMemory = %v, want the arithmetic", err)
	}
}

func TestNewID_Shape(t *testing.T) {
	id, err := NewID()
	if err != nil || !ValidID(id) {
		t.Fatalf("NewID = %q, %v", id, err)
	}
	for _, bad := range []string{"", "evs-", "evs-0123456789ABCDEF", "trg-0123456789abcdef", "evs-0123456789abcdef0"} {
		if ValidID(bad) {
			t.Errorf("ValidID(%q) = true", bad)
		}
	}
}

// What is OrkStack's is cleared from what a caller writes, and carried from
// what is stored, whatever field is added to it.
func TestOutputOnly_IsNeverACallers(t *testing.T) {
	fill := func(text string, n int64) *orkstackv1.EventSource {
		src := &orkstackv1.EventSource{}
		m := src.ProtoReflect()
		fields := m.Descriptor().Fields()
		for i := range fields.Len() {
			switch fd := fields.Get(i); {
			case fd.IsList() || fd.IsMap():
			case fd.Kind() == protoreflect.StringKind:
				m.Set(fd, protoreflect.ValueOfString(text))
			case fd.Kind() == protoreflect.Int64Kind:
				m.Set(fd, protoreflect.ValueOfInt64(n))
			case fd.Kind() == protoreflect.BoolKind:
				m.Set(fd, protoreflect.ValueOfBool(true))
			case fd.Kind() == protoreflect.MessageKind:
				m.Mutable(fd)
			}
		}
		return src
	}
	stored, next := fill("stored", 7), fill("caller", 9)
	CarryOutputOnly(stored, next)
	cleared := fill("caller", 9)
	ClearOutputOnly(cleared)
	fields := next.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		output := fieldClass[string(fd.Name())] == classOutput
		if fd.IsList() || fd.IsMap() {
			continue
		}
		if cleared.ProtoReflect().Has(fd) == output && fd.Kind() != protoreflect.EnumKind && fd.Kind() != protoreflect.Int32Kind {
			t.Errorf("%s: cleared %v", fd.Name(), !output)
		}
		switch got := next.ProtoReflect().Get(fd); fd.Kind() {
		case protoreflect.StringKind:
			if (got.String() == "stored") != output {
				t.Errorf("%s is %q", fd.Name(), got.String())
			}
		case protoreflect.Int64Kind:
			if (got.Int() == 7) != output {
				t.Errorf("%s is %d", fd.Name(), got.Int())
			}
		}
	}
	// Nothing of the stored source is shared with it.
	next.GetPause().Code = "X"
	if stored.GetPause().GetCode() == "X" {
		t.Error("a write changed the stored source's pause")
	}
}

// The durations a workflow is pinned with have a range each: a boot with one
// outside it, or that does not parse, does not start.
func TestSettings_Durations(t *testing.T) {
	with := func(env, v string) (Settings, error) {
		return SettingsFromEnv(func(k string) (string, bool) { return v, k == env })
	}
	for env, tc := range map[string]struct {
		read             func(Settings) time.Duration
		low, high, unset time.Duration
	}{
		EnvReconcile:          {func(s Settings) time.Duration { return s.Reconcile }, 15 * time.Second, 10 * time.Minute, time.Minute},
		EnvReadmit:            {func(s Settings) time.Duration { return s.Readmit }, time.Minute, 30 * time.Minute, 5 * time.Minute},
		EnvInstanceMaxAge:     {func(s Settings) time.Duration { return s.InstanceMaxAge }, 2 * time.Hour, 720 * time.Hour, 168 * time.Hour},
		EnvRestartMaxInterval: {func(s Settings) time.Duration { return s.RestartMaxInterval }, time.Second, time.Hour, 5 * time.Minute},
	} {
		for _, d := range []time.Duration{tc.low, tc.high} {
			if s, err := with(env, d.String()); err != nil || tc.read(s) != d {
				t.Errorf("%s=%s: %s, %v", env, d, tc.read(s), err)
			}
		}
		if s, err := with(env, " "); err != nil || tc.read(s) != tc.unset {
			t.Errorf("%s unset: %s, %v", env, tc.read(s), err)
		}
		for _, v := range []string{"x", "5", (tc.low - 1).String(), (tc.high + 1).String(), "-1m"} {
			if _, err := with(env, v); err == nil || !strings.Contains(err.Error(), env) {
				t.Errorf("%s=%s: %v", env, v, err)
			}
		}
	}
}

// TestSettings_OnByDefault: a deployment that sets nothing has event sources
// on (DF-2) and the asserted opt-in off (DF-6); either is turned by its
// setting.
func TestSettings_OnByDefault(t *testing.T) {
	unset, err := SettingsFromEnv(func(string) (string, bool) { return "", false })
	if err != nil || !unset.Enabled || unset.AllowAsserted || !DefaultSettings().Enabled {
		t.Fatalf("unset = enabled %v, allow_asserted %v, %v; want on, and the opt-in off", unset.Enabled, unset.AllowAsserted, err)
	}
	off, err := SettingsFromEnv(func(k string) (string, bool) { return "false", k == EnvEnabled })
	if err != nil || off.Enabled {
		t.Fatalf("%s=false = %v, %v; want off", EnvEnabled, off.Enabled, err)
	}
}

// A first-party name written the way it was spelt before names were
// snake_case is refused with the new spelling (E158-D6), never read as a
// registry reference.
func TestSource_TheOldFirstPartySpellingIsRefusedWithTheNewOne(t *testing.T) {
	s := validSource()
	s.Uses = "nats-jetstream"
	err := Validate(s, limits)
	if err == nil || !strings.Contains(err.Error(), "nats_jetstream") {
		t.Fatalf("uses: nats-jetstream must be refused, naming nats_jetstream: %v", err)
	}
	s.Uses = "nats_jetstream"
	if err := Validate(s, limits); err != nil {
		t.Fatalf("uses: nats_jetstream refused: %v", err)
	}
}

// A map target names an Orkflow input, so it follows the name rule.
func TestSource_AMapTargetIsAnInputName(t *testing.T) {
	s := validSource()
	s.Map = map[string]*orkstackv1.MapRule{"order-id": {Pointer: "/id"}}
	if err := Validate(s, limits); err == nil || !strings.Contains(err.Error(), "order-id") {
		t.Fatalf("map target order-id must be refused: %v", err)
	}
}

// A pool the source stores is a pool: refused at save with the pool rule's own
// words, the snake spelling offered for a hyphen, never accepted to fail at
// every load.
func TestSource_Validate_PoolRefusalsSayWhy(t *testing.T) {
	for pool, want := range map[string]string{
		"build-x":                      "write it build_x",
		"x__internal_session_creation": "OrkStack reserves",
		"Build":                        "not a name",
	} {
		src := validSource()
		src.Pool = pool
		err := Validate(src, limits)
		var e *Error
		if !errors.As(err, &e) || e.Field != "pool" || !strings.Contains(e.Message, want) {
			t.Errorf("Validate(pool %q) = %v, want a refusal of pool saying %q", pool, err, want)
		}
	}
	src := validSource()
	src.Pool = "build_x"
	if err := Validate(src, limits); err != nil {
		t.Errorf("Validate(pool build_x) = %v", err)
	}
}

// A name, Orkflow or namespace written the v0.4.0 way is refused with the
// spelling to write instead.
func TestSource_Validate_HyphenRefusalsOfferTheSnakeSpelling(t *testing.T) {
	for field, tc := range map[string]struct {
		edit func(*orkstackv1.EventSource)
		want string
	}{
		"name":      {func(s *orkstackv1.EventSource) { s.Name = "order-created" }, "write it order_created"},
		"orkflow":   {func(s *orkstackv1.EventSource) { s.OrkflowName = "handle-order" }, "write it handle_order"},
		"namespace": {func(s *orkstackv1.EventSource) { s.Namespace = "team-a" }, "write it team_a"},
	} {
		src := validSource()
		tc.edit(src)
		var e *Error
		err := Validate(src, limits)
		if !errors.As(err, &e) || e.Field != field || !strings.Contains(e.Message, tc.want) {
			t.Errorf("Validate(%s hyphenated) = %v, want a refusal of %s offering %q", field, err, field, tc.want)
		}
	}
}
