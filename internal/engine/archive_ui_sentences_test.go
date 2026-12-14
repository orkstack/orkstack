package engine_test

import (
	"os"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The UI reads which losses a run's archive states by a part of each
// sentence (ui/src/lib/runArchive.ts). A reworded sentence must change that
// part with it, or the run page stops saying what the archive lacks.
func TestArchiveLossSentences_TheUIReadsThemByAPartOfThem(t *testing.T) {
	src, err := os.ReadFile("../../ui/src/lib/runArchive.ts")
	must.OKf(t, err, "read runArchive.ts")
	for sentence, part := range map[string]string{
		engine.RunRowsTooLargeSentence:     "task rows are larger than its archive can hold",
		engine.RunPayloadsTooLargeSentence: "input and output are not kept either",
	} {
		if !strings.Contains(sentence, part) {
			t.Errorf("the engine sentence %q no longer contains %q", sentence, part)
		}
		if !strings.Contains(string(src), "'"+part+"'") {
			t.Errorf("ui/src/lib/runArchive.ts does not match on %q", part)
		}
	}
}
