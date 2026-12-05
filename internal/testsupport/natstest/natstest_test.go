package natstest

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
)

func TestImages_ArePinned(t *testing.T) {
	root, err := dextest.RepoRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Image(root); err != nil {
		t.Error(err)
	}
	if _, err := BoxImage(root); err != nil {
		t.Error(err)
	}
}

func TestImageFrom(t *testing.T) {
	digest := "@sha256:" + strings.Repeat("a", 64)
	for name, tc := range map[string]struct {
		data string
		ok   bool
	}{
		"pinned, after a comment": {"# why\n\nnats:2.15.3-alpine" + digest + "\n", true},
		"a tag alone":             {"nats:2.15.3-alpine\n", false},
		"not the alpine build":    {"nats:2.15.3" + digest, false},
		"two images":              {"nats:2.15.3-alpine" + digest + "\nnats:2.15.4-alpine" + digest, false},
		"none":                    {"# nothing\n", false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := imageFrom(ImageFile, tc.data, pinnedServer)
			if (err == nil) != tc.ok {
				t.Errorf("imageFrom(%q) error %v, want ok %v", tc.data, err, tc.ok)
			}
		})
	}
}

func TestPublishCommand_QuotesEveryArgument(t *testing.T) {
	n := &NATS{ID: "abc", box: "natsio/nats-box:0.20.2@sha256:" + strings.Repeat("b", 64)}
	got := n.PublishCommand("orders.eu", "it's here")
	for _, want := range []string{"'container:abc'", "'pub'", "'orders.eu'", `'it'\''s here'`} {
		if !strings.Contains(got, want) {
			t.Errorf("PublishCommand = %s, missing %s", got, want)
		}
	}
}
