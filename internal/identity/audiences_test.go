package identity

import (
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestAudienceAllowed: an audience is allowed only by an exact pattern or a
// pattern whose trailing `*` matches any rest; no pattern allows nothing.
func TestAudienceAllowed(t *testing.T) {
	for _, tc := range []struct {
		patterns []string
		audience string
		want     bool
	}{
		{nil, "sts.amazonaws.com", false},
		{[]string{"sts.amazonaws.com"}, "sts.amazonaws.com", true},
		{[]string{"sts.amazonaws.com"}, "sts.amazonaws.com.evil", false},
		{[]string{"https://vault.example/*"}, "https://vault.example/v1/auth", true},
		{[]string{"https://vault.example/*"}, "https://vault.example", false},
		{[]string{"*"}, "anything", true},
		{[]string{"a*b"}, "a*b", true},
		{[]string{"a*b"}, "axb", false},
	} {
		if got := AudienceAllowed(tc.patterns, tc.audience); got != tc.want {
			t.Errorf("AudienceAllowed(%v, %q) = %v, want %v", tc.patterns, tc.audience, got, tc.want)
		}
	}
}

// TestCheckAudiences: the first identity whose audience the namespace does
// not allow is refused IDENTITY_NOT_PERMITTED, naming the field, the task
// and the audience; a definition that asks for none passes any policy.
func TestCheckAudiences(t *testing.T) {
	wf := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{
		{Id: "plain"},
		{Id: "apply", Identities: []*orkstackv1.IdentityRef{{Name: "aws", Audience: "sts.amazonaws.com"}, {Name: "vault", Audience: "vault"}}},
	}}
	if err := CheckAudiences("payments", nil, []string{"sts.amazonaws.com", "vault"}, wf); err != nil {
		t.Fatalf("allowed: %v", err)
	}
	err := CheckAudiences("payments", nil, []string{"sts.amazonaws.com"}, wf)
	var refused *AudienceNotPermittedError
	if !errors.As(err, &refused) || refused.Field() != "tasks[1].identities[1].audience" ||
		!strings.Contains(err.Error(), "IDENTITY_NOT_PERMITTED") || !strings.Contains(err.Error(), `"vault"`) {
		t.Fatalf("err = %v, want IDENTITY_NOT_PERMITTED at tasks[1].identities[1].audience", err)
	}
	if err := CheckAudiences("payments", nil, nil, &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "plain"}}}); err != nil {
		t.Fatalf("a definition asking for nothing: %v", err)
	}
	if err := CheckAudiences("payments", nil, nil, wf); !errors.As(err, &refused) || !strings.Contains(err.Error(), "allows no audience") {
		t.Fatalf("no policy: err = %v", err)
	}
}

// TestCheckAudiences_Reserved: an identity whose audience is reserved (the
// engine's own auth.public_url, or an attesting issuer's audience) is refused
// IDENTITY_AUDIENCE_RESERVED, whatever the namespace's policy allows, before
// the policy is asked. The comparison ignores case and one trailing slash,
// so it refuses more, never less (e63-design.md seam 7).
func TestCheckAudiences_Reserved(t *testing.T) {
	reserved := []string{"https://ork.acme.dev", "https://ork.acme.dev/orker"}
	allowAll := []string{"https://ork.acme.dev/*", "sts.amazonaws.com"}
	for _, audience := range []string{"https://ork.acme.dev", "https://ork.acme.dev/", "HTTPS://ORK.acme.dev/orker", "https://ork.acme.dev/orker/"} {
		wf := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "apply", Identities: []*orkstackv1.IdentityRef{{Name: "x", Audience: audience}}}}}
		err := CheckAudiences("payments", reserved, allowAll, wf)
		var refused *AudienceReservedError
		if !errors.As(err, &refused) || refused.Field() != "tasks[0].identities[0].audience" ||
			!strings.Contains(err.Error(), ReasonAudienceReserved) || !strings.Contains(err.Error(), audience) {
			t.Errorf("%s: err = %v; want %s at tasks[0].identities[0].audience", audience, err, ReasonAudienceReserved)
		}
	}
	// A broad pattern that covers a reserved audience is not refused; a
	// near neighbour of one is not reserved.
	ok := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "apply", Identities: []*orkstackv1.IdentityRef{
		{Name: "x", Audience: "https://ork.acme.dev/other"}, {Name: "y", Audience: "sts.amazonaws.com"}}}}}
	if err := CheckAudiences("payments", reserved, allowAll, ok); err != nil {
		t.Fatalf("audiences that are not reserved: %v", err)
	}
}
