package accessdoc_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/orkstack/orkstack/internal/accessdoc"
)

// FuzzAccessDocument holds the reader of an authored access document, which
// a person or a pipeline writes, to what it claims (proof-plan.md,
// FuzzAccessDocument): it never panics; a document it accepts exports to one
// it reads back as the same document; and a plan from that document to its
// own export has no step.
func FuzzAccessDocument(f *testing.F) {
	for _, seed := range []string{
		full, header, header + "roles: []\n",
		header + "bindings:\n  - name: b\n    role: viewer\n    scope: orkflow:a/b\n    subjects:\n      - user:x:y\n    orker_ids_any: false\n",
		header + "service_accounts:\n  - name: s\n    keys:\n      - kid: k\n        public_key_pem: \"x\\ny\"\n",
		header + "disabled:\n  - \"yes\"\n",
		header + "roles:\n  - name: r\n    description: \"a: b\"\n    permissions:\n      - \"#x\"\n",
		"roles: [", "", header + "---\n" + header, header + "roles: &r []\nbindings: *r\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, source []byte) {
		doc, err := accessdoc.Parse(source)
		if err != nil {
			return
		}
		out, err := accessdoc.Export(doc)
		if err != nil {
			t.Fatalf("an accepted document does not export: %v", err)
		}
		again, err := accessdoc.Parse([]byte(out))
		if err != nil {
			t.Fatalf("the export of an accepted document does not read: %v\n%s", err, out)
		}
		// A key's id is the one thing an export leaves out of what may be
		// authored: the engine derives it.
		for _, sa := range doc.GetServiceAccounts() {
			for _, k := range sa.GetKeys() {
				k.Kid = ""
			}
		}
		if !proto.Equal(doc, again) {
			t.Fatalf("the export reads back as another document:\n%v\n%v\n%s", doc, again, out)
		}
		plan, err := accessdoc.PlanAccess(doc, again, accessdoc.Options{Prune: true})
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range plan.Steps {
			if accessdoc.Actionable(s.GetAction()) {
				t.Fatalf("a plan to the document's own export has a step: %s", s.GetSummary())
			}
		}
	})
}
