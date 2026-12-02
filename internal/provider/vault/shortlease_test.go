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

// shortLeaseFault is a Vault whose leases are cut to what is left of the
// token that reads them, as Vault's are: lives[i] is what the i-th login's
// token has left when it reads.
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

// TestCredential_ALeaseCutShortByItsLoginIsReadAgainOnce: a lease shorter than
// a credential may be, because the login that read it is near its end, is read
// once more from a fresh login; one that is still too short is refused, naming
// the role's ttl, and never read a third time.
func TestCredential_ALeaseCutShortByItsLoginIsReadAgainOnce(t *testing.T) {
	for _, c := range []struct {
		name       string
		path       string
		kubernetes bool
		lives      []int
		logins     int64
		want       time.Duration // zero: refused
	}{
		{"a lease read late in its login", "database/creds/app", false, []int{20, 600}, 2, 10 * time.Minute},
		{"a lease too short from any login", "database/creds/app", false, []int{20, 20, 20}, 2, 0},
		{"a lease long enough", "database/creds/app", false, []int{600}, 1, 10 * time.Minute},
		{"a kubernetes token read late in its login", "k8s-prod/creds/ci", true, []int{20, 600}, 2, 10 * time.Minute},
		{"a kubernetes token too short from any login", "k8s-prod/creds/ci", true, []int{20, 20, 20}, 2, 0},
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
					t.Fatalf("a lease too short from any login = %v, %v", b.Lifetime, err)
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
