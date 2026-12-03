package identity

import (
	"testing"
	"time"
)

// The namespace's key user's token names the namespace and its id, and
// nothing of a run: the provider's role trusts that subject alone.
func TestBuildPayloadKeyClaims(t *testing.T) {
	now := time.Unix(1700000000, 0)
	c, err := BuildPayloadKeyClaims(PayloadKeyClaimsInput{Issuer: "https://ork.example", Deployment: "orkstack", Namespace: "payments",
		NamespaceID: "ns_x", Audience: "sts.amazonaws.com", SubjectFormat: string(FormatOrk), Now: now, JTI: "j1"})
	if err != nil {
		t.Fatal(err)
	}
	if c["sub"] != "ork:namespace:payments:payload-keys" || c["aud"] != "sts.amazonaws.com" || c["ork_namespace_id"] != "ns_x" ||
		c["exp"] != now.Add(PayloadKeyTokenLife).Unix() {
		t.Fatalf("claims = %v", c)
	}
	for _, k := range []string{"ork_run", "ork_task", "ork_orkflow"} {
		if _, ok := c[k]; ok {
			t.Errorf("the key user's token carries %s", k)
		}
	}
	if _, err := BuildPayloadKeyClaims(PayloadKeyClaimsInput{Issuer: "https://ork.example", Namespace: "payments", Audience: "a",
		SubjectFormat: string(FormatOrk), Now: now, JTI: "j"}); err == nil {
		t.Fatal("a token with no namespace id was built")
	}
}
