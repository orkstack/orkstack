package image

import (
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

var digest = "ghcr.io/acme/ork-provider-gcp@sha256:" + strings.Repeat("9c", 32)

func declare(t testing.TB, body string) (*Provider, error) {
	t.Helper()
	var b strings.Builder
	b.WriteString("providers:\n  gcp:\n    type: image\n")
	for _, line := range strings.Split(strings.TrimRight(body, "\n"), "\n") {
		b.WriteString("    " + line + "\n")
	}
	set, err := provider.ParseWith([]byte(b.String()), map[string]provider.Type{"image": Type{}})
	if err != nil {
		return nil, err
	}
	p, _ := set.ByName("gcp")
	return p.(*Provider), nil
}

// TestNew_TheSpecsExample: provider-contract.md §2's declaration reads as
// it says, and the defaults fill what it leaves out.
func TestNew_TheSpecsExample(t *testing.T) {
	p, err := declare(t, "uses: "+digest+`
audience: //iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/ork/providers/ork
with:
  project: acme-prod
network: default
resources:
  cpu: "0.5"
  memory: 256Mi
timeout: 30s
max_lifetime: 1h
`)
	if err != nil {
		t.Fatal(err)
	}
	cpu, memory := p.Resources()
	if p.Image() != digest || p.With()["project"] != "acme-prod" || p.Network() != NetworkDefault || cpu != "0.5" || memory != "256Mi" ||
		p.Timeout() != 30*time.Second || p.MaxLifetime() != time.Hour || p.LoginScheme() != "login" || p.Type() != "image" {
		t.Fatalf("read %+v", p)
	}
	p, err = declare(t, "uses: "+digest+"\naudience: a\n")
	if err != nil {
		t.Fatal(err)
	}
	cpu, memory = p.Resources()
	if p.Network() != NetworkDefault || cpu != "0.25" || memory != "128Mi" || p.Timeout() != 0 || p.MaxLifetime() != 12*time.Hour || p.With() != nil {
		t.Fatalf("defaults %+v", p)
	}
	p, err = declare(t, "uses: "+digest+"\naudience: a\nmax_lifetime: unbounded\n")
	if err != nil || !p.Unbounded() || p.Describe().Fields["max_lifetime"] != "unbounded" {
		t.Fatalf("unbounded: %v, %+v", err, p)
	}
}

func TestNew_Refusals(t *testing.T) {
	for name, body := range map[string]string{
		"no image":                "audience: a\n",
		"a tag":                   "uses: ghcr.io/acme/p:1.0\naudience: a\n",
		"a tag and a digest":      "uses: ghcr.io/acme/p:1.0@sha256:" + strings.Repeat("9c", 32) + "\naudience: a\n",
		"a catalog name":          "uses: p\naudience: a\n",
		"no audience":             "uses: " + digest + "\n",
		"host network":            "uses: " + digest + "\naudience: a\nnetwork: host\n",
		"with not a mapping":      "uses: " + digest + "\naudience: a\nwith: [a]\n",
		"with an ambiguous value": "uses: " + digest + "\naudience: a\nwith:\n  flag: yes\n",
		"with an anchor":          "uses: " + digest + "\naudience: a\nwith:\n  a: &x 1\n  b: *x\n",
		"memory under the floor":  "uses: " + digest + "\naudience: a\nresources:\n  memory: 16Mi\n",
		"no cpu":                  "uses: " + digest + "\naudience: a\nresources:\n  cpu: \"0\"\n",
		"a gpu":                   "uses: " + digest + "\naudience: a\nresources:\n  gpu: \"1\"\n",
		"a long timeout":          "uses: " + digest + "\naudience: a\ntimeout: 1h\n",
		"a lifetime past a month": "uses: " + digest + "\naudience: a\nmax_lifetime: 800h\n",
		"a lifetime of a second":  "uses: " + digest + "\naudience: a\nmax_lifetime: 1s\n",
		"an unknown key":          "uses: " + digest + "\naudience: a\ncommand: sh\n",
	} {
		if _, err := declare(t, body); err == nil {
			t.Errorf("%s: declared", name)
		}
	}
}

// TestParse_TheFixedGrammar: an image provider's references follow one
// grammar Parse can check alone, and their policy strings are the
// family's.
func TestParse_TheFixedGrammar(t *testing.T) {
	p, err := declare(t, "uses: "+digest+"\naudience: a\n")
	if err != nil {
		t.Fatal(err)
	}
	accept := []provider.Ref{
		{Kind: provider.KindSecret, Locator: "projects/acme/secrets/db#password"},
		{Kind: provider.KindSecret, Locator: "kms/key", Ciphertext: []byte("sealed")},
		{Kind: provider.KindCredential, Locator: "database/creds/rw", Params: map[string]string{"ttl": "1h"}},
		{Kind: provider.KindCredential},
	}
	for _, ref := range accept {
		if _, err := p.Parse(ref); err != nil {
			t.Errorf("Parse(%+v) = %v", ref, err)
		}
	}
	refuse := []provider.Ref{
		{Kind: provider.KindSecret},
		{Kind: provider.KindSecret, Locator: "a", Params: map[string]string{"ttl": "1h"}},
		{Kind: provider.KindCredential, Locator: "a", Ciphertext: []byte("x")},
		{Kind: provider.KindCredential, Locator: "a b"},
		{Kind: provider.KindCredential, Locator: "a", Params: map[string]string{"Bad Key": "x"}},
		{Kind: 9, Locator: "a"},
	}
	for _, ref := range refuse {
		if _, err := p.Parse(ref); err == nil {
			t.Errorf("Parse(%+v) accepted", ref)
		}
	}
	for _, c := range []struct {
		ref  provider.Ref
		want string
	}{
		{provider.Ref{Kind: provider.KindSecret, Locator: "projects/acme/secrets/db#password"}, "gcp:projects/acme/secrets/db"},
		{provider.Ref{Kind: provider.KindCredential, Locator: "database/creds/rw"}, "gcp:database/creds/rw"},
		{provider.Ref{Kind: provider.KindCredential}, "gcp:login:payments-app"},
	} {
		got, err := provider.Policy(p, c.ref, "payments-app")
		if err != nil || got != c.want {
			t.Errorf("Policy(%+v) = %q, %v; want %q", c.ref, got, err, c.want)
		}
	}
}

// FuzzImageParse: Parse never panics, and what it accepts has a policy
// string of the family's shape and no locator that spells a login.
func FuzzImageParse(f *testing.F) {
	for _, s := range [][3]string{{"secret", "projects/a#b", ""}, {"credential", "", ""}, {"credential", "db/rw", "ttl=1h"},
		{"secret", "login:x", ""}, {"credential", "a b", ""}, {"secret", "", "k=v"}} {
		f.Add(s[0], s[1], s[2])
	}
	p := &Provider{name: "gcp", audience: "a", image: digest}
	f.Fuzz(func(t *testing.T, kind, locator, param string) {
		ref := provider.Ref{Kind: provider.KindSecret, Locator: locator}
		if kind == "credential" {
			ref.Kind = provider.KindCredential
		}
		if k, v, ok := strings.Cut(param, "="); ok {
			ref.Params = map[string]string{k: v}
		}
		parsed, err := p.Parse(ref)
		if err != nil {
			return
		}
		policy, err := provider.Policy(p, parsed.Ref, "payments-app")
		if err != nil {
			return
		}
		if !strings.HasPrefix(policy, "gcp:") || (parsed.Ref.Locator != "" && strings.HasPrefix(policy, "gcp:login:")) {
			t.Fatalf("Parse accepted %+v with policy %q", ref, policy)
		}
	})
}
