package dsl

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// Each refusal of a hyphenated name offers the snake spelling, quotes the
// value, and keeps its field prefix.
func TestSnakeHint_HyphenatedNamesAreOfferedTheirSnakeSpelling(t *testing.T) {
	for _, tc := range []struct {
		site       string
		err        func() error
		want, hint string
	}{
		{"devices entry", func() error {
			return validateDevices(0, &orkstackv1.Task{Id: "t", Devices: []string{"my-gpu"}})
		}, `task "t": ` + "`devices:`" + ` entry: profile name "my-gpu" is not a name`, "write it my_gpu"},
		{"over_artifact producer", func() error {
			_, _, err := ParseOverArtifact("list-all/rows.jsonl")
			return err
		}, `producer task id "list-all" is not a name`, "write it list_all"},
		{"artifact input", func() error { return checkArtifactInputName("inputs.data-set", "data-set") },
			`inputs.data-set: artifact input name "data-set" is not a name`, "write it data_set"},
		{"output name", func() error { return checkOutputName("my-out") },
			`outputs.my-out: output name "my-out" is not a name`, "write it my_out"},
	} {
		err := tc.err()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want it to contain %q", tc.site, err, tc.want)
			continue
		}
		if !strings.Contains(err.Error(), tc.hint) {
			t.Errorf("%s: error = %v, want %q", tc.site, err, tc.hint)
		}
	}
}
