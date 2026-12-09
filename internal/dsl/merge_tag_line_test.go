package dsl_test

import (
	"errors"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

// TestRefuseMergeTags_NamesTheLineOfTheMergeItself: go-yaml dates a node from
// its first property, so a node whose anchor and tag, or anchor and <<, are on
// two lines starts on the anchor's. The refusal names the line of the tag or
// the << itself, the one an author must change, however the node is reached.
func TestRefuseMergeTags_NamesTheLineOfTheMergeItself(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		line         int
	}{
		{"the tag a line after the anchor, reached by an alias", "0: &a \n !!merge\nm:  *a ", 2},
		{"the tag a line after the anchor", "n: &a\n  !!merge 3\n", 2},
		{"the tag after the anchor and a comment", "n: &a # the anchor\n  # a note\n  !!merge 3\n", 3},
		{"a << a line after its anchor", "n: &a\n  <<\n", 2},
		{"the tag before the anchor, on one line", "n: !!merge &a 3\n", 1},
		{"the tag in its verbatim form", "n: &a\n  !<tag:yaml.org,2002:merge> 3\n", 2},
		{"a tagged key after its anchor", "&k\n!!merge s: x\n", 2},
		{"CRLF line ends", "n: &a\r\n  !!merge 3\r\n", 2},
		{"lone CR line ends", "n: &a\r  !!merge 3\r", 2},
		{"a multi-byte character before the node", "names: [é, &a\n !!merge x]\n", 2},
		{"flow style", "{n: &a\n !!merge 3}\n", 2},
		{"a # inside the anchor's name", "n: &a#x\n !!merge 3\n", 2},
		{"blank lines between the anchor and the tag", "n: &a\n\n\n  !!merge 3\n", 4},
		{"a comment line between the anchor and the tag", "n: &a\n#x\n !!merge 3\n", 3},
		{"a line separator before the tag's line", "a: 1\u2028n: !!merge 3\n   #\nfoo: x\n", 2},
		{"a next-line break before the tag's line", "a: 1\u0085n: !!merge 3\n   #\nfoo: x\n", 2},
		{"a byte-order mark before the node", "\ufeff{n: &a\n !!merge 3}\n", 2},
		{"a map value's tag after its anchor", "m:\n  k: &a\n    !!merge {}\n", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := dsl.RefuseMergeTags([]byte(tc.source), mergeTagShape{})
			var refused *dsl.MergeTagError
			if !errors.As(err, &refused) {
				t.Fatalf("RefuseMergeTags(%q) = %v, want a MergeTagError", tc.source, err)
			}
			if refused.Line != tc.line {
				t.Errorf("RefuseMergeTags(%q) names line %d, want %d", tc.source, refused.Line, tc.line)
			}
			if refused.Path == "" && tc.source[0] != '&' {
				t.Errorf("RefuseMergeTags(%q) names no path", tc.source)
			}
		})
	}
}
