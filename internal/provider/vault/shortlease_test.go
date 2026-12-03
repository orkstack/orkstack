package vault

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

// shortLeaseFault is a Vault whose leases last lives[i] seconds when the
// i-th login reads them: a second login would read a longer one.
func shortLeaseFault(t *testing.T, path string, kubernetes bool, lives ...int) (*fault, *atomic.Int64) {
	t.Helper()
	f := newFault(t)
	var logins atomic.Int64
	f.on(loginPath, func(w http.ResponseWriter, _ *http.Request) {
		n := logins.Add(1)
		_, _ = w.Write([]byte(loginBody(fmt.Sprintf("hvs.%d", n), 3600)))
	})
	f.on(revokePath, status(204))
	f.on("PUT sys/leases/revoke", status(204))
	answer := func(w http.ResponseWriter, r *http.Request) {
		var n int
		_, _ = fmt.Sscanf(r.Header.Get("X-Vault-Token"), "hvs.%d", &n)
		life := lives[min(n, len(lives))-1]
		data := `{"username":"u","password":"p"}`
		if kubernetes {
			data = `{"service_account_token":"t","service_account_name":"app","service_account_namespace":"ci"}`
		}
		_, _ = fmt.Fprintf(w, `{"lease_id":"%s/%d","lease_duration":%d,"renewable":true,"data":%s}`, path, n, life, data)
	}
	if kubernetes {
		f.on("POST "+path, answer)
	} else {
		f.on("GET "+path, answer)
	}
	return f, &logins
}

// TestCredential_ALeaseTooShortIsRefused: a lease shorter than a credential
// may be is refused, naming its ttl, from the one login, and never read again:
// its ttl is the role's or the secret's, which nothing asked again changes.
func TestCredential_ALeaseTooShortIsRefused(t *testing.T) {
	for _, c := range []struct {
		name       string
		path       string
		kubernetes bool
		lives      []int
		logins     int64
		want       time.Duration // zero: refused
	}{
		{"a lease too short", "database/creds/app", false, []int{20, 600}, 1, 0},
		{"a lease long enough", "database/creds/app", false, []int{600}, 1, 10 * time.Minute},
		{"a kubernetes token too short", "k8s-prod/creds/ci", true, []int{20, 600}, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, logins := shortLeaseFault(t, c.path, c.kubernetes, c.lives...)
			p, err := declare(t, "address: "+f.server.URL+"\naudience: a\nca_file: "+faultCA(t, f)+"\nwrite_mounts:\n  k8s-prod: kubernetes\n")
			if err != nil {
				t.Fatal(err)
			}
			s, err := p.Login(context.Background(), "app", provider.Attempt{}, identity)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := p.Parse(provider.Ref{Kind: provider.KindCredential, Locator: c.path})
			if err != nil {
				t.Fatal(err)
			}
			b, err := s.Credential(context.Background(), ref)
			if c.want == 0 {
				if provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "lease-ttl-20s-under-30s") {
					t.Fatalf("a lease too short = %v, %v", b.Lifetime, err)
				}
			} else if err != nil || b.Lifetime != c.want || provider.ValidBundle(b) != nil {
				t.Fatalf("credential = %s, %v; want %s", b.Lifetime, err, c.want)
			}
			if n := logins.Load(); n != c.logins {
				t.Fatalf("%d logins; want %d", n, c.logins)
			}
		})
	}
}
