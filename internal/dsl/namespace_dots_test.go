package dsl_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

const dottedDocument = `apiVersion: orkstack/v1
kind: Orkflow
namespace: team_a.prod
name: deploy
version: 1.2.3
shared_with:
  - namespace: team_b.dev
  - orkflow: team_c.ops/release
tasks:
  - id: ship
    uses: shell
`

// T-NS-3: a dotted namespace compiles, in the document, shared_with and a ref.
func TestCompile_DottedNamespaceCompilesAndShares(t *testing.T) {
	wf, err := dsl.Compile([]byte(dottedDocument))
	if err != nil {
		t.Fatalf("a dotted namespace must compile: %v", err)
	}
	if wf.GetNamespace() != "team_a.prod" {
		t.Fatalf("namespace = %q", wf.GetNamespace())
	}
	got := wf.GetSharedWith()
	if len(got) != 2 || got[0].GetNamespace() != "team_b.dev" || got[1].GetOrkflow() != "team_c.ops/release" {
		t.Fatalf("shared_with = %v", got)
	}
	if err := dsl.ValidNamespace("team_a.prod"); err != nil {
		t.Fatal(err)
	}
	if err := dsl.ValidNamespace("team-a.prod"); err == nil || !strings.Contains(err.Error(), `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`) {
		t.Fatalf("a refusal states the dotted rule: %v", err)
	}
}

func TestParseOrkflowUses_DottedOwnerOnly(t *testing.T) {
	ref, ok, err := dsl.ParseOrkflowUses("orkflow:team_a.prod/notify_block@1.0.0")
	if err != nil || !ok || ref.Namespace != "team_a.prod" || ref.Name != "notify_block" {
		t.Fatalf("ref = %+v ok=%v err=%v", ref, ok, err)
	}
	for _, in := range []string{
		"orkflow:team_a.prod/notify.block@1.0.0",
		"orkflow:notify.block@1.0.0",
		"orkflow:team_a..prod/notify@1.0.0",
	} {
		if _, _, err := dsl.ParseOrkflowUses(in); err == nil {
			t.Errorf("%q must be refused", in)
		}
	}
}

func TestCompile_DottedNamesElsewhereAreRefused(t *testing.T) {
	for name, doc := range map[string]string{
		"orkflow name":                    strings.Replace(dottedDocument, "name: deploy", "name: de.ploy", 1),
		"task id":                         strings.Replace(dottedDocument, "id: ship", "id: sh.ip", 1),
		"pool":                            strings.Replace(dottedDocument, "uses: shell", "uses: shell\n    pool: a.b", 1),
		"shared orkflow name":             strings.Replace(dottedDocument, "team_c.ops/release", "team_c.ops/rel.ease", 1),
		"shared_with dotted bare orkflow": strings.Replace(dottedDocument, "team_c.ops/release", "team_c.ops", 1),
	} {
		if _, err := dsl.Compile([]byte(doc)); err == nil {
			t.Errorf("%s: a dotted value must be refused", name)
		}
	}
}
