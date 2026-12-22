package docscheck

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestDocs_DeployRolloutParagraphHoldsUnderRequestDecoding holds docs/DEPLOY.md's
// rollout paragraph to what the API now does: a request field the other
// release removed is refused, naming it; a field it never knew is ignored.
func TestDocs_DeployRolloutParagraphHoldsUnderRequestDecoding(t *testing.T) {
	doc := readFile(t, filepath.Join(repoRoot(t), "docs", "DEPLOY.md"))
	_, rest, found := strings.Cut(doc, "**During a rollout.**")
	if !found {
		t.Fatal(`docs/DEPLOY.md has no "**During a rollout.**" paragraph`)
	}
	paragraph, _, _ := strings.Cut(rest, "\n\n")
	flat := strings.Join(strings.Fields(paragraph), " ")
	if !strings.Contains(flat, "A request field that the other release removed is refused, naming it; a field it never knew is ignored.") {
		t.Errorf("docs/DEPLOY.md's rollout paragraph does not state that a request field the other release removed is refused, naming it, while a field it never knew is ignored:\n%s", paragraph)
	}
}
