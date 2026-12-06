package eventsources

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func specSource() *orkstackv1.EventSource {
	src := validSource()
	src.Id = "evs-0123456789abcdef"
	src.Image = "ghcr.io/acme/source@sha256:" + strings.Repeat("b", 64)
	src.With = &structpb.Struct{Fields: map[string]*structpb.Value{"stream": structpb.NewStringValue("ORDERS"), "tls": structpb.NewBoolValue(true)}}
	src.Env = map[string]string{"LOG": "debug"}
	src.Secrets = []*orkstackv1.SecretRef{{Name: "creds", Source: "env:NATS_CREDS"}}
	src.Resources = &orkstackv1.ResourceRequest{Cpu: "500m", Memory: "256Mi"}
	src.Concurrency = 4
	src.JudgingRevision = 7
	return src
}

var specImage = Image{Contracts: []int32{1}, Profiles: []int32{1}}

func TestServiceSpec_DigestStable(t *testing.T) {
	_, a, da, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, b, db, err := BuildServiceSpec(proto.Clone(specSource()).(*orkstackv1.EventSource), specImage, Limits{}, 0)
	if err != nil || string(a) != string(b) || da != db {
		t.Fatalf("one source built two specs:\n%s\n%s", a, b)
	}
	changed := specSource()
	changed.Concurrency = 2
	if _, _, dc, _ := BuildServiceSpec(changed, specImage, Limits{}, 0); dc == da {
		t.Fatal("a service field changed and the digest did not")
	}
	judged := specSource()
	judged.Rate = 50
	judged.Match = nil
	if _, _, dj, _ := BuildServiceSpec(judged, specImage, Limits{}, 0); dj != da {
		t.Fatal("a judging field changed the service spec")
	}
	spec, err := ReadServiceSpec(a)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Delivery != "at-least-once" || spec.Concurrency != 4 || spec.Limits.MaxBodyBytes != DefaultMaxMessageBytes ||
		spec.Limits.AnswerSeconds != 30 || spec.Limits.HoldSeconds != 960 || string(spec.With) != `{"stream":"ORDERS","tls":true}` ||
		spec.Secrets[0] != (SpecSecret{Name: "creds", Source: "env:NATS_CREDS"}) {
		t.Fatalf("spec = %+v", spec)
	}
}

func TestHoldSeconds_IsOneTryTwoParksAndAMinute(t *testing.T) {
	for _, tc := range []struct{ park, want int }{{0, 960}, {300, 960}, {60, 480}, {600, 1560}} {
		if got := HoldSeconds(tc.park); got != tc.want {
			t.Errorf("HoldSeconds(%d) = %d; want %d", tc.park, got, tc.want)
		}
		if tc.park > 0 {
			if got := ParkSeconds(tc.want); got != tc.park {
				t.Errorf("ParkSeconds(%d) = %d; want %d", tc.want, got, tc.park)
			}
		}
	}
}

func TestReadServiceSpec_StrictUnknownFormatRefused(t *testing.T) {
	_, body, _, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string]string{
		"format 2":      strings.Replace(string(body), `"format":1`, `"format":2`, 1),
		"unknown field": strings.Replace(string(body), `"format":1`, `"format":1,"later":true`, 1),
		"trailing":      string(body) + "{}",
		"not JSON":      "spec",
		"no source id":  strings.Replace(string(body), `"id":"evs-0123456789abcdef"`, `"id":"x"`, 1),
	} {
		if _, err := ReadServiceSpec([]byte(raw)); !errors.Is(err, ErrSpecUnreadable) {
			t.Errorf("%s: err = %v; want ErrSpecUnreadable", name, err)
		}
	}
}

func TestJudgingSpec_CarriesOnlyJudgingFields(t *testing.T) {
	src := specSource()
	_, body, digest, err := BuildJudgingSpec(src, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	spec, got, err := ReadJudgingSpec(body)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Revision != 7 || got.GetJudgingRevision() != 7 || got.GetName() != src.GetName() || got.GetOrkflowName() != src.GetOrkflowName() ||
		len(got.GetMatch()) != 1 || got.GetRate() != DefaultRate {
		t.Fatalf("judging source = %v", got)
	}
	for _, leak := range []string{"ORDERS", "env:NATS_CREDS", "256Mi", "debug", src.GetImage()} {
		if strings.Contains(string(body), leak) {
			t.Fatalf("the judging spec carries a service field (%s): %s", leak, body)
		}
	}
	service := specSource()
	service.Concurrency = 1
	if _, _, d2, _ := BuildJudgingSpec(service, Limits{}); d2 != digest {
		t.Fatal("a service field changed the judging spec")
	}
	stray := strings.Replace(string(body), `"name":"order-created"`, `"name":"order-created","uses":"x"`, 1)
	if _, _, err := ReadJudgingSpec([]byte(stray)); !errors.Is(err, ErrSpecUnreadable) || !strings.Contains(err.Error(), "uses") {
		t.Fatalf("a judging spec carrying uses: %v", err)
	}
	if _, _, err := ReadJudgingSpec([]byte(strings.Replace(string(body), `"format":1`, `"format":9`, 1))); !errors.Is(err, ErrSpecUnreadable) {
		t.Fatalf("format 9: %v", err)
	}
}

func FuzzServiceSpecRecord(f *testing.F) {
	_, body, _, _ := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	f.Add(body)
	f.Add([]byte(`{"format":1}`))
	f.Add([]byte(`{"format":2,"eventSource":{"id":"evs-0123456789abcdef","name":"a"}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		spec, err := ReadServiceSpec(raw)
		if err != nil {
			if !errors.Is(err, ErrSpecUnreadable) {
				t.Fatalf("an unreadable spec answered %v", err)
			}
			return
		}
		if spec.Format != SpecFormat || !ValidID(spec.Source.ID) || !ValidName(spec.Source.Name) {
			t.Fatalf("a spec that reads has %+v", spec)
		}
		again, _, err := encodeSpec(spec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadServiceSpec(again); err != nil {
			t.Fatalf("a spec that reads does not read again once written: %v", err)
		}
	})
}

func FuzzJudgingSpecRecord(f *testing.F) {
	_, body, _, _ := BuildJudgingSpec(specSource(), Limits{})
	f.Add(body)
	f.Add([]byte(`{"format":1,"revision":1,"source":{"id":"evs-0123456789abcdef","name":"a","uses":"x"}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		_, src, err := ReadJudgingSpec(raw)
		if err != nil {
			if !errors.Is(err, ErrSpecUnreadable) {
				t.Fatalf("an unreadable spec answered %v", err)
			}
			return
		}
		if src.GetUses() != "" || src.GetWith() != nil || len(src.GetSecrets()) != 0 || len(src.GetEnv()) != 0 || src.GetImage() != "" {
			t.Fatalf("a judging spec that reads carries a service field: %v", src)
		}
	})
}

// TestReadServiceSpec_ANumberNobodyWouldWrite: an Orker keeps the deadlines it is
// given, so a spec whose numbers are out of range is not read, each at its own bound.
func TestReadServiceSpec_ANumberNobodyWouldWrite(t *testing.T) {
	for name, set := range map[string]func(*SpecLimits, int){
		"stop": func(l *SpecLimits, over int) { l.StopSeconds = MaxStopSeconds + over }, "hold": func(l *SpecLimits, over int) { l.HoldSeconds = maxHoldSeconds + over },
		"status": func(l *SpecLimits, over int) { l.StatusSeconds = maxStepSeconds + over }, "startup": func(l *SpecLimits, over int) { l.StartupSeconds = maxStepSeconds + over },
		"alive": func(l *SpecLimits, over int) { l.AliveSeconds = maxStepSeconds + over }, "orphan": func(l *SpecLimits, over int) { l.OrphanSeconds = maxStepSeconds + over },
		"poll": func(l *SpecLimits, over int) { l.PollWaitSeconds = maxStepSeconds + over }, "answer": func(l *SpecLimits, over int) { l.AnswerSeconds = maxStepSeconds + over },
		"settle": func(l *SpecLimits, over int) { l.SettleSeconds = maxStepSeconds + over }, "body": func(l *SpecLimits, over int) { l.MaxBodyBytes = MaxMessageBytesCeiling + int64(over) },
		"attributes": func(l *SpecLimits, over int) { l.MaxAttributesBytes = MaxAttributesBytes + over },
	} {
		for over, read := range map[int]bool{0: true, 1: false} {
			spec, _, _, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			set(&spec.Limits, over)
			body, _, err := encodeSpec(spec)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ReadServiceSpec(body); (err == nil) != read || err != nil && !errors.Is(err, ErrSpecUnreadable) {
				t.Errorf("%s, over by %d: %v", name, over, err)
			}
		}
	}
}

// TestServiceSpec_ASecretsGrantIsInItsDigest: a secret's grant, ciphertext
// and unmask are part of the spec an instance runs, so each changes the
// digest when set; a spec with none of them is the same bytes as before
// they existed, and they read back as written.
func TestServiceSpec_ASecretsGrantIsInItsDigest(t *testing.T) {
	built, _, _, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	with := func(secs ...SpecSecret) ServiceSpec {
		spec := built
		spec.Secrets = secs
		return spec
	}
	raw, base, err := EncodeServiceSpec(with(SpecSecret{Name: "q", Source: "vault:kv/q"}))
	if err != nil || strings.Contains(string(raw), "grant") || strings.Contains(string(raw), "ciphertext") || strings.Contains(string(raw), "unmasked") {
		t.Fatalf("a secret with no grant writes the new keys: %s, %v", raw, err)
	}
	seen := map[string]string{base: "none"}
	for name, sec := range map[string]SpecSecret{
		"grant":      {Name: "q", Source: "vault:kv/q", Grant: "reader"},
		"ciphertext": {Name: "q", Source: "vault:kv/q", Grant: "reader", Ciphertext: "YWJj"},
		"unmasked":   {Name: "q", Source: "vault:kv/q", Grant: "reader", Unmasked: true},
	} {
		raw, digest, err := EncodeServiceSpec(with(sec))
		if err != nil {
			t.Fatal(err)
		}
		if other, dup := seen[digest]; dup {
			t.Errorf("%s has the digest of %s", name, other)
		}
		seen[digest] = name
		back, err := ReadServiceSpec(raw)
		if err != nil || len(back.Secrets) != 1 || back.Secrets[0] != sec {
			t.Errorf("%s read back as %+v, %v", name, back.Secrets, err)
		}
	}
}

// TestServiceSpec_DeclaresIdentityReadsTheGrant: a secret read through a
// grant is one whose grant is set, as a source document writes it. A
// source written "grant:<name>" declares nothing: slice 1 of P14e read that
// prefix, which no document writes, and so held no source's grant secret.
func TestServiceSpec_DeclaresIdentityReadsTheGrant(t *testing.T) {
	for name, tc := range map[string]struct {
		secrets []SpecSecret
		want    bool
	}{
		"none":                       {nil, false},
		"an Orker's own":             {[]SpecSecret{{Name: "t", Source: "env:TOKEN"}}, false},
		"read through a grant":       {[]SpecSecret{{Name: "q", Source: "vault:kv/q", Grant: "reader"}}, true},
		"a grant: source, no grant":  {[]SpecSecret{{Name: "q", Source: "grant:reader"}}, false},
		"one of two through a grant": {[]SpecSecret{{Name: "t", Source: "env:TOKEN"}, {Name: "q", Source: "vault:kv/q", Grant: "g"}}, true},
		"decrypted through a grant":  {[]SpecSecret{{Name: "k", Source: "aws-kms:key", Grant: "g", Ciphertext: "YWJj"}}, true},
	} {
		if got := (ServiceSpec{Secrets: tc.secrets}).DeclaresIdentity(); got != tc.want {
			t.Errorf("%s: DeclaresIdentity = %t, want %t", name, got, tc.want)
		}
	}
}

// TestBuildServiceSpec_CarriesASecretsGrant: what a document's secret says
// of its grant reaches the spec its instances run.
func TestBuildServiceSpec_CarriesASecretsGrant(t *testing.T) {
	got := specSecrets([]*orkstackv1.SecretRef{{Name: "q", Source: "vault:kv/q", Grant: "reader", Ciphertext: "YWJj", Unmasked: true}})
	if len(got) != 1 || got[0] != (SpecSecret{Name: "q", Source: "vault:kv/q", Grant: "reader", Ciphertext: "YWJj", Unmasked: true}) {
		t.Fatalf("secrets = %+v", got)
	}
}

// TestBuildServiceSpec_CarriesIdentitiesAndCredentials: what a document
// declares of its identities and credentials reaches the spec its
// instances run, each refresh policy written as its resolved name.
func TestBuildServiceSpec_CarriesIdentitiesAndCredentials(t *testing.T) {
	ids := specIdentities([]*orkstackv1.IdentityRef{
		{Name: "bus", Audience: "https://bus.example", TtlSeconds: 900},
		{Name: "api", Audience: "api", Refresh: orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT},
	})
	want := []SpecIdentity{
		{Name: "bus", Audience: "https://bus.example", TTLSeconds: 900, Refresh: "REFRESH_POLICY_REQUIRED"},
		{Name: "api", Audience: "api", Refresh: "REFRESH_POLICY_BEST_EFFORT"},
	}
	if len(ids) != 2 || ids[0] != want[0] || ids[1] != want[1] {
		t.Fatalf("identities = %+v", ids)
	}
	creds := specCredentials([]*orkstackv1.CredentialRef{
		{Name: "aws", Grant: "sqs-read"},
		{Name: "db", Grant: "pg", Path: "database/creds/ro", Params: map[string]string{"ttl": "1h"},
			Refresh: orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT},
	})
	if len(creds) != 2 || creds[0].Name != "aws" || creds[0].Grant != "sqs-read" || creds[0].Refresh != "REFRESH_POLICY_REQUIRED" ||
		creds[0].Path != "" || creds[0].Params != nil ||
		creds[1].Path != "database/creds/ro" || creds[1].Params["ttl"] != "1h" || creds[1].Refresh != "REFRESH_POLICY_BEST_EFFORT" {
		t.Fatalf("credentials = %+v", creds)
	}
	src := specSource()
	src.Identities = []*orkstackv1.IdentityRef{{Name: "bus", Audience: "https://bus.example"}}
	src.Credentials = []*orkstackv1.CredentialRef{{Name: "aws", Grant: "sqs-read"}}
	spec, raw, _, err := BuildServiceSpec(src, specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	back, err := ReadServiceSpec(raw)
	if err != nil || len(back.Identities) != 1 || back.Identities[0] != spec.Identities[0] ||
		len(back.Credentials) != 1 || back.Credentials[0].Grant != "sqs-read" || !back.DeclaresIdentity() {
		t.Fatalf("read back %+v, %v", back, err)
	}
}

// TestServiceSpec_NoIdentitiesWritesTheSameBytes: a spec that declares no
// identity or credential is the bytes it was before they existed, so no
// running source's digest moves.
func TestServiceSpec_NoIdentitiesWritesTheSameBytes(t *testing.T) {
	_, raw, _, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "identities") || strings.Contains(string(raw), "credentials") {
		t.Fatalf("a spec with neither writes the keys: %s", raw)
	}
}

func TestServiceSpec_DeclaresIdentityReadsIdentitiesAndCredentials(t *testing.T) {
	for name, tc := range map[string]struct {
		spec ServiceSpec
		want bool
	}{
		"an identity":  {ServiceSpec{Identities: []SpecIdentity{{Name: "bus", Audience: "a", Refresh: "REFRESH_POLICY_REQUIRED"}}}, true},
		"a credential": {ServiceSpec{Credentials: []SpecCredential{{Name: "aws", Grant: "g", Refresh: "REFRESH_POLICY_REQUIRED"}}}, true},
		"neither":      {ServiceSpec{}, false},
	} {
		if got := tc.spec.DeclaresIdentity(); got != tc.want {
			t.Errorf("%s: DeclaresIdentity = %t, want %t", name, got, tc.want)
		}
	}
}

// TestReadServiceSpec_AnIdentityOrCredentialItCannotHold: a stored spec
// whose identity or credential no build would write is not read.
func TestReadServiceSpec_AnIdentityOrCredentialItCannotHold(t *testing.T) {
	built, _, _, err := BuildServiceSpec(specSource(), specImage, Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	okID := SpecIdentity{Name: "bus", Audience: "a", Refresh: "REFRESH_POLICY_REQUIRED"}
	okCred := SpecCredential{Name: "aws", Grant: "g", Refresh: "REFRESH_POLICY_REQUIRED"}
	for name, mutate := range map[string]func(*ServiceSpec){
		"no refresh": func(s *ServiceSpec) { id := okID; id.Refresh = ""; s.Identities = []SpecIdentity{id} },
		"unspecified refresh": func(s *ServiceSpec) {
			id := okID
			id.Refresh = "REFRESH_POLICY_UNSPECIFIED"
			s.Identities = []SpecIdentity{id}
		},
		"an unknown refresh":    func(s *ServiceSpec) { c := okCred; c.Refresh = "sometimes"; s.Credentials = []SpecCredential{c} },
		"an identity no name":   func(s *ServiceSpec) { id := okID; id.Name = ""; s.Identities = []SpecIdentity{id} },
		"an identity no aud":    func(s *ServiceSpec) { id := okID; id.Audience = ""; s.Identities = []SpecIdentity{id} },
		"a negative ttl":        func(s *ServiceSpec) { id := okID; id.TTLSeconds = -1; s.Identities = []SpecIdentity{id} },
		"a credential no grant": func(s *ServiceSpec) { c := okCred; c.Grant = ""; s.Credentials = []SpecCredential{c} },
		"a credential bad name": func(s *ServiceSpec) { c := okCred; c.Name = "Bad"; s.Credentials = []SpecCredential{c} },
		"an identity twice":     func(s *ServiceSpec) { s.Identities = []SpecIdentity{okID, okID} },
		"a credential twice":    func(s *ServiceSpec) { s.Credentials = []SpecCredential{okCred, okCred} },
		"too many identities": func(s *ServiceSpec) {
			for i := range MaxIdentities + 1 {
				id := okID
				id.Name = "id-" + string(rune('a'+i))
				s.Identities = append(s.Identities, id)
			}
		},
	} {
		spec := built
		mutate(&spec)
		raw, _, err := EncodeServiceSpec(spec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadServiceSpec(raw); !errors.Is(err, ErrSpecUnreadable) {
			t.Errorf("%s: read = %v, want ErrSpecUnreadable", name, err)
		}
	}
	spec := built
	spec.Identities, spec.Credentials = []SpecIdentity{okID}, []SpecCredential{okCred}
	raw, _, err := EncodeServiceSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadServiceSpec(raw); err != nil {
		t.Fatalf("a well-formed spec was refused: %v", err)
	}
}
