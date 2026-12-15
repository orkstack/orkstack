package authz_test

import (
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
)

// A closed policy spares only the ids auth.admins names: every other shape of
// id, malformed ones included, is disabled.
func TestFailClosed_OnlyConfiguredAdminIDsAreSpared(t *testing.T) {
	cfg, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:alice", "serviceaccount:ops"}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := authz.Compile(nil, cfg, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	closed := base.Restricted(nil, true)
	for _, id := range []string{"user:corp:alice", "serviceaccount:ops"} {
		if closed.Disabled(id) {
			t.Errorf("configured admin %q is disabled", id)
		}
	}
	for _, id := range []string{"service:corp:alice", "serviceaccount:bob", "orker:alice", "user:corp", "user:other:alice", "user:", "", "alice"} {
		if !closed.Disabled(id) {
			t.Errorf("%q is not disabled on a closed policy", id)
		}
	}
}
