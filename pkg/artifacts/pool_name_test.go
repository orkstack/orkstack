package artifacts

import (
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/task"
)

// The registry stores two routing targets — default_pool and allowed_pools —
// and the engine's pool resolver reads them. A name this store accepts and
// dispatch refuses is a value nothing can ever honour, so the two rules must
// be the same rule. They are not the same CODE, and the reason is layering,
// not the compiler: nothing stops this package importing internal/task, but
// doing so from a non-test file would pull the Temporal SDK into the build of
// every program that stores an artifact. So they are the same rule by
// measurement, here, in a test — which no importer of this package builds.
//
// The import above is the whole point of the file: it is the only place
// pkg/artifacts names internal/task, and it exists to make drift a test
// failure rather than a stored value dispatch must reject.

// poolCorpus is spelled out rather than generated, so a reader can see exactly
// what is claimed. The four names in the first invalid group are the ones
// review measured slipping through cleanComponentPattern. The last two cannot
// be written out: a name is a pattern AND a length, and a corpus of short
// names measures only half the rule — the half that hid a 201-byte namespace
// the compiler accepted and the registry refused (namespace_name_test.go).
var poolCorpus = []struct {
	pool     string
	routable bool
}{
	// routable
	{"main", true}, {"gpu", true}, {"gpu_2", true}, {"a", true}, {"x1", true}, {"ork_pool", true}, {"gpu_1", true}, {"a__b", true},
	// not routable, and once stored anyway
	{"GPU", false}, {"Main", false}, {"gpu.1", false}, {"1gpu", false},
	// not routable, never stored: hyphens (the v0.4.0 spelling), spaces, paths
	{"-gpu", false}, {"ork-pool", false}, {"gpu-1", false}, {"ork pool", false}, {"gpu/1", false}, {"..", false}, {"gpu~1", false}, {"_gpu", false},
	// not routable though it matches the name rule: its channel would be
	// another pool's pin-creation channel
	{"build__internal_session_creation", false}, {"__internal_session_creation", false},
	// the longest pool both rules accept, and the shortest they must refuse
	{strings.Repeat("p", maxPoolName), true}, {strings.Repeat("p", maxPoolName+1), false},
}

// TestNamespacePools_AreExactlyThePoolsDispatchCanReach is the pin: for every
// name, the registry and the only pool->queue translation in the tree agree.
func TestNamespacePools_AreExactlyThePoolsDispatchCanReach(t *testing.T) {
	for _, entry := range poolCorpus {
		pool := entry.pool
		stored := validNamespacePools(&orkstackv1.Namespace{
			Name:         "probe",
			DefaultPool:  pool,
			AllowedPools: []string{pool},
		}) == nil
		_, dispatchErr := task.QueueForPool(pool, "")
		routable := dispatchErr == nil

		if routable != entry.routable || stored != entry.routable {
			t.Errorf("pool %q: dispatch routes it = %v, the registry stores it = %v, want both %v", pool, routable, stored, entry.routable)
		}
		switch {
		case stored && !routable:
			t.Errorf("the registry stores pool %q, dispatch refuses it (%v): a stored routing "+
				"target no dispatch can honour", pool, dispatchErr)
		case routable && !stored:
			t.Errorf("dispatch routes pool %q, the registry refuses to store it: a namespace "+
				"cannot name a pool its own tasks may use", pool)
		}
	}
}

// TestNamespacePools_UnsetDefaultIsTheBuiltInPool covers the one name the
// corpus above cannot: empty. In a document it means "unset", and it resolves
// to the built-in pool — which must be the same built-in pool dispatch uses,
// or an unset default_pool would route somewhere else entirely.
func TestNamespacePools_UnsetDefaultIsTheBuiltInPool(t *testing.T) {
	if DefaultPool != task.DefaultPool {
		t.Fatalf("artifacts.DefaultPool = %q, internal/task.DefaultPool = %q; the registry and "+
			"dispatch must mean the same pool", DefaultPool, task.DefaultPool)
	}
	if err := validNamespacePools(&orkstackv1.Namespace{
		Name:         "probe",
		AllowedPools: []string{DefaultPool},
	}); err != nil {
		t.Errorf("an unset default_pool with %q allowed was refused: %v", DefaultPool, err)
	}
	// An allow-list entry, unlike default_pool, is a name and not an absence.
	if err := validNamespacePools(&orkstackv1.Namespace{
		Name:         "probe",
		AllowedPools: []string{""},
	}); !errors.Is(err, ErrInvalidNamespace) {
		t.Errorf("allowed_pools [\"\"] = %v, want ErrInvalidNamespace: an empty entry names no pool", err)
	}
}

// TestNamespacePools_RejectTheCaseReviewMeasured names the four values
// explicitly, so a future loosening of the pattern fails on the exact
// regression rather than on an abstraction.
func TestNamespacePools_RejectTheCaseReviewMeasured(t *testing.T) {
	for _, pool := range []string{"GPU", "Main", "gpu.1", "1gpu"} {
		for _, ns := range []*orkstackv1.Namespace{
			{Name: "probe", DefaultPool: pool},
			{Name: "probe", AllowedPools: []string{DefaultPool, pool}},
		} {
			if err := validNamespacePools(ns); !errors.Is(err, ErrInvalidNamespace) {
				t.Errorf("validNamespacePools(%v) = %v, want ErrInvalidNamespace for pool %q",
					ns, err, pool)
			}
		}
	}
}

// TestNamespaceRegistry_RefusalsOfAHyphenOfferTheSnakeSpelling: a namespace or
// pool written the v0.4.0 way is refused by the store with the spelling to
// write instead (AGENTS.md §7: validated, never sanitized).
func TestNamespaceRegistry_RefusalsOfAHyphenOfferTheSnakeSpelling(t *testing.T) {
	if err := validNamespaceName("team-a"); !errors.Is(err, ErrInvalidNamespace) || !strings.Contains(err.Error(), "write it team_a") {
		t.Errorf("validNamespaceName(team-a) = %v, want ErrInvalidNamespace offering team_a", err)
	}
	for _, ns := range []*orkstackv1.Namespace{
		{Name: "probe", DefaultPool: "build-x"},
		{Name: "probe", AllowedPools: []string{DefaultPool, "build-x"}},
	} {
		if err := validNamespacePools(ns); !errors.Is(err, ErrInvalidNamespace) || !strings.Contains(err.Error(), "write it build_x") {
			t.Errorf("validNamespacePools(%v) = %v, want ErrInvalidNamespace offering build_x", ns, err)
		}
	}
	if err := checkSourceAdmission(SourceAdmission{EventSource: "s", Pool: "x__internal_session_creation"}); err == "" || !strings.Contains(err, "pool") {
		t.Errorf("checkSourceAdmission with a session-creation pool = %q, want a pool refusal", err)
	}
}

// ORK_ORKER_NAMESPACES with a hyphen: refused, with the spelling to write.
func TestParseNamespaces_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	_, err := ParseNamespaces([]string{"team_a", "team-b"})
	if !errors.Is(err, ErrInvalidNamespace) || !strings.Contains(err.Error(), "write it team_b") {
		t.Fatalf("ParseNamespaces = %v, want ErrInvalidNamespace offering team_b", err)
	}
}

func TestNamespaceKey_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	if _, err := NamespaceKey("team-a"); !errors.Is(err, ErrInvalidNamespace) || !strings.Contains(err.Error(), "write it team_a") {
		t.Fatalf("NamespaceKey(team-a) = %v, want ErrInvalidNamespace offering team_a", err)
	}
}

// A dotted namespace's commits live under its own prefix: RunCommitPrefix and
// CommitKey agree for it, and the prefix of `a` covers no key of `a.b`, nor
// the other way round (a dot implies no hierarchy, AGENTS.md §7).
func TestCommitKeys_ADottedNamespaceHasItsOwnPrefix(t *testing.T) {
	const run, taskID = "ork-0123456789abcdef", "build"
	prefixOf := map[string]string{}
	keyOf := map[string]string{}
	for _, ns := range []string{"a", "a.b", "team_a.prod"} {
		prefix, err := RunCommitPrefix(ns, run)
		if err != nil {
			t.Fatalf("RunCommitPrefix(%q) = %v", ns, err)
		}
		key, err := CommitKey(ns, run, taskID)
		if err != nil {
			t.Fatalf("CommitKey(%q) = %v", ns, err)
		}
		if !strings.HasPrefix(key, prefix) {
			t.Errorf("CommitKey(%q) = %q is outside RunCommitPrefix = %q", ns, key, prefix)
		}
		prefixOf[ns], keyOf[ns] = prefix, key
	}
	for _, pair := range [][2]string{{"a", "a.b"}, {"a.b", "a"}, {"a", "team_a.prod"}} {
		if strings.HasPrefix(keyOf[pair[1]], prefixOf[pair[0]]) {
			t.Errorf("the prefix of %q (%q) covers the key of %q (%q)", pair[0], prefixOf[pair[0]], pair[1], keyOf[pair[1]])
		}
	}
}
