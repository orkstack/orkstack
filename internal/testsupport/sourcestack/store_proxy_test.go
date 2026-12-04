package sourcestack

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/faultproxy"
)

// TestRefuseWrites: an Orker's store passes reads always, and refuses writes
// with 503 only while RefuseWrites holds; what it passes reaches the store
// through the Orker's fault proxy.
func TestRefuseWrites(t *testing.T) {
	var seen []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	o := &Orker{Store: faultproxy.New(t, strings.TrimPrefix(upstream.URL, "http://"))}
	s := &Stack{t: t}
	base := "http://" + s.serveStore(o) + "/bucket/key"
	do := func(method string) int {
		req, err := http.NewRequestWithContext(t.Context(), method, base, strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for _, tc := range []struct {
		refuse bool
		method string
		want   int
	}{
		{false, http.MethodPut, http.StatusOK},
		{true, http.MethodGet, http.StatusOK},
		{true, http.MethodHead, http.StatusOK},
		{true, http.MethodPut, http.StatusServiceUnavailable},
		{true, http.MethodPost, http.StatusServiceUnavailable},
		{true, http.MethodDelete, http.StatusServiceUnavailable},
		{false, http.MethodDelete, http.StatusOK},
	} {
		o.RefuseWrites(tc.refuse)
		if got := do(tc.method); got != tc.want {
			t.Fatalf("refuse=%v %s = %d; want %d", tc.refuse, tc.method, got, tc.want)
		}
	}
	if want := "PUT GET HEAD DELETE"; strings.Join(seen, " ") != want {
		t.Fatalf("the store saw %v; want %s", seen, want)
	}
}
