package api

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/names"
)

// T-NS-4: the boundaries that take a namespace on a dotted one, one by one.
func TestNamespaceBoundaries_AcceptADottedNamespace(t *testing.T) {
	const ns = "team_a.prod"
	if !namespaceOrEmpty("") || !namespaceOrEmpty(ns) || namespaceOrEmpty("a..b") || namespaceOrEmpty("team-a") {
		t.Error("namespaceOrEmpty: empty or a namespace, nothing else")
	}
	if err := checkCommitRequest(&orkstackv1.CommitResultRequest{Namespace: ns, RunId: "ork-1", TaskId: "build", CommitKey: "k", Preflight: true}); err != nil {
		t.Errorf("the commit-record RPC in %s: %v", ns, err)
	}
	if err := checkCommitRequest(&orkstackv1.CommitResultRequest{Namespace: ns, RunId: "ork-1", TaskId: "bu.ild", CommitKey: "k", Preflight: true}); err == nil {
		t.Error("a dotted task id in a commit request is refused")
	}
	if err := checkMintRequest(&orkstackv1.MintAttemptTokensRequest{Namespace: ns, RunId: "ork-1", TaskId: "build"}); err != nil &&
		strings.Contains(err.Error(), "names") {
		t.Errorf("the mint in %s: %v", ns, err)
	}
	if got, err := sourceNamespace(ns); err != nil || got != ns {
		t.Errorf("sourceNamespace(%q) = %q, %v", ns, got, err)
	}
	if _, err := sourceNamespace("team_a..prod"); err == nil || !strings.Contains(err.Error(), names.NamespacePattern) {
		t.Errorf("the refusal states the dotted rule: %v", err)
	}
	if got, err := namespaceOf(ns); err != nil || got != ns {
		t.Errorf("namespaceOf(%q) = %q, %v", ns, got, err)
	}
	if err := validNamespaceName(ns); err != nil {
		t.Errorf("validNamespaceName(%q) = %v", ns, err)
	}
	if err := validNamespaceName("team_a."); err == nil {
		t.Error("a trailing dot is refused")
	}
	if sourceName("or.ders") == nil {
		t.Error("a source's name holds no dot")
	}
}

// The run-key RPC takes the namespace an Orker names: a dotted one is not a
// malformed request.
func TestGetPayloadKey_ADottedNamespaceIsNotMalformed(t *testing.T) {
	use := []*orkstackv1.Role{{Name: "keys", Permissions: []string{"payload.key.use"}}}
	s, _, _ := keyService(t, use, &orkstackv1.Binding{Name: "b", Role: "keys", Scope: "pool:main", Subjects: []string{"serviceaccount:orker-1"}})
	_, err := s.GetPayloadKey(asOrker("enforce", anOrker), connect.NewRequest(&orkstackv1.GetPayloadKeyRequest{Namespace: "team_a.prod", RunId: "ork-1"}))
	if connect.CodeOf(err) == connect.CodeInvalidArgument && strings.Contains(err.Error(), "namespace") {
		t.Fatalf("a dotted namespace was refused as malformed: %v", err)
	}
	_, err = s.GetPayloadKey(asOrker("enforce", anOrker), connect.NewRequest(&orkstackv1.GetPayloadKeyRequest{Namespace: "team_a..prod", RunId: "ork-1"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a namespace with an empty segment must be InvalidArgument: %v", err)
	}
	_ = context.Background
}

// The event-source door offers the snake spelling for a name or namespace
// written the v0.4.0 way.
func TestSourceDoor_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	if _, err := sourceNamespace("team-a"); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "write it team_a") {
		t.Errorf("sourceNamespace(team-a) = %v, want InvalidArgument offering team_a", err)
	}
	if err := sourceName("order-events"); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "write it order_events") {
		t.Errorf("sourceName(order-events) = %v, want InvalidArgument offering order_events", err)
	}
}

// The anchor of a refusal comes from the store's real output, never from the
// words in it: a pool called budget_x, or the hint "write it budget_x", does
// not steer it.
func TestNamespaceSpecField_RealRefusalsAnchorOnTheirField(t *testing.T) {
	for _, tc := range []struct {
		name string
		ns   *orkstackv1.Namespace
		want string
	}{
		{"allowed pool with a budget hint", &orkstackv1.Namespace{Name: "team_a", AllowedPools: []string{"budget-x"}}, "settings.allowed_pools"},
		{"default pool with a pool hint", &orkstackv1.Namespace{Name: "team_a", DefaultPool: "default-pool"}, "settings.default_pool"},
		{"allowed pool with an allowed_pools hint", &orkstackv1.Namespace{Name: "team_a", AllowedPools: []string{"allowed-pools"}}, "settings.allowed_pools"},
		{"default left out of the allow-list", &orkstackv1.Namespace{Name: "team_a", AllowedPools: []string{"gpu"}}, "settings.allowed_pools"},
		{"allow-list named budget, default left out", &orkstackv1.Namespace{Name: "team_a", AllowedPools: []string{"budget"}, DefaultPool: "main"}, "settings.allowed_pools"},
		{"negative max_running", &orkstackv1.Namespace{Name: "budget", MaxRunning: -1}, "settings.max_running"},
		{"empty budget", &orkstackv1.Namespace{Name: "team_a", Budget: &orkstackv1.Budget{}}, "settings.budget"},
	} {
		err := artifacts.ValidateNamespaceSpec(tc.ns)
		if err == nil {
			t.Fatalf("%s: ValidateNamespaceSpec accepted %v", tc.name, tc.ns)
		}
		if got := namespaceSpecField(err); got != tc.want {
			t.Errorf("%s: namespaceSpecField(%q) = %q, want %q", tc.name, err, got, tc.want)
		}
	}
}

// The mint, commit and key requests refuse a hyphenated namespace or task id
// with the snake spelling, quoting the value.
func TestMintScope_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	for _, tc := range []struct {
		site string
		err  error
		want string
	}{
		{"mint namespace", checkMintRequest(&orkstackv1.MintAttemptTokensRequest{Namespace: "team-a", RunId: "ork-1", TaskId: "build"}),
			`namespace: namespace "team-a" is not a namespace`},
		{"mint task", checkMintRequest(&orkstackv1.MintAttemptTokensRequest{Namespace: "team_a", RunId: "ork-1", TaskId: "build-it"}),
			`task_id "build-it" is not a name`},
		{"commit namespace", checkCommitRequest(&orkstackv1.CommitResultRequest{Namespace: "team-a", RunId: "ork-1", TaskId: "build"}),
			`namespace: namespace "team-a" is not a namespace`},
		{"commit task", checkCommitRequest(&orkstackv1.CommitResultRequest{Namespace: "team_a", RunId: "ork-1", TaskId: "build-it"}),
			`task_id "build-it" is not a name`},
	} {
		if tc.err == nil || !strings.Contains(tc.err.Error(), tc.want) || !strings.Contains(tc.err.Error(), "write it ") {
			t.Errorf("%s: error = %v, want %q and a snake spelling", tc.site, tc.err, tc.want)
		}
	}
	// GetPayloadKey: the same, through the RPC.
	use := []*orkstackv1.Role{{Name: "keys", Permissions: []string{"payload.key.use"}}}
	s, _, _ := keyService(t, use, &orkstackv1.Binding{Name: "b", Role: "keys", Scope: "pool:main", Subjects: []string{"serviceaccount:orker-1"}})
	_, err := s.GetPayloadKey(asOrker("enforce", anOrker), connect.NewRequest(&orkstackv1.GetPayloadKeyRequest{RunId: "ork-1", Namespace: "team-a"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || err == nil || !strings.Contains(err.Error(), "write it team_a") {
		t.Errorf("GetPayloadKey(team-a) = %v, want InvalidArgument offering team_a", err)
	}
}
