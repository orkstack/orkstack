package listfilter_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/names"
)

// A namespace-valued field holds its whole value to the namespace rule; a dot
// is a namespace's alone. ListNamespaces' name is one, and a pool or an
// Orkflow's name is not.
func TestCompile_NamespaceRuleTakesDotsAndNothingElseDoes(t *testing.T) {
	ns := namespacesSpec(t)
	for _, v := range []string{"team_a.prod", "a.json", "payments", ""} {
		if _, err := ns.Compile(parseAll(t, "name="+v)); err != nil {
			t.Errorf("name=%q: %v", v, err)
		}
	}
	if _, err := ns.Compile(parseAll(t, "name=team_a.prod,payments")); err != nil {
		// an "in" list is the form name=a,b
		t.Errorf("in-list: %v", err)
	}
	for _, v := range []string{"a..b", ".a", "a.", "A.b", "a-b", "a/b"} {
		got := refusal(t, ns, "name="+v)
		if !strings.Contains(got, names.NamespacePattern) {
			t.Errorf("name=%q: refusal %q does not state the dotted rule", v, got)
		}
	}
	// A prefix filter is a fragment: unchanged, still a plain string prefix.
	if _, err := ns.Compile(parseAll(t, "name^team_a.")); err != nil {
		t.Errorf("a prefix of a dotted namespace: %v", err)
	}
	// Every other NAME field refuses a dot.
	runs := runsSpec(t)
	if got := refusal(t, runs, "orkflow_name=a.b"); !strings.Contains(got, names.Pattern) || strings.Contains(got, names.NamespacePattern) {
		t.Errorf("orkflow_name=a.b refusal %q states the plain rule", got)
	}
	pools := specOf(t, &orkstackv1.ListPoolsRequest{})
	if _, err := pools.Compile(parseAll(t, "name=a.b")); err == nil {
		t.Error("a pool's name holds no dot")
	}
}

// Audit, the webhook list and the delivery list filter on a namespace's whole
// value: `namespace=team_a.prod` is accepted, `namespace=a..b` refused, and a
// pattern that stays a plain prefix (`namespace^team_a.`) still is.
func TestCompile_NamespaceFieldsOfAuditWebhooksAndDeliveries(t *testing.T) {
	for name, req := range map[string]proto.Message{
		"audit":      &orkstackv1.ListAuditRecordsRequest{},
		"webhooks":   &orkstackv1.ListWebhooksRequest{},
		"deliveries": &orkstackv1.ListDeliveriesRequest{},
	} {
		spec := specOf(t, req)
		for _, ok := range []string{"namespace=team_a.prod", "namespace=team_a.prod,team_b", "namespace^team_a.", "namespace~prod"} {
			if _, err := spec.Compile(parseAll(t, ok)); err != nil {
				t.Errorf("%s: %s: %v", name, ok, err)
			}
		}
		for _, bad := range []string{"namespace=a..b", "namespace!=a.", "namespace=A.b"} {
			if got := refusal(t, spec, bad); !strings.Contains(got, names.NamespacePattern) {
				t.Errorf("%s: %s: refusal %q does not state the dotted rule", name, bad, got)
			}
		}
	}
}
