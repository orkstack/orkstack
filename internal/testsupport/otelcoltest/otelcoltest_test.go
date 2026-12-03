package otelcoltest

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
)

func TestImage_IsPinnedAndTheStacksOwn(t *testing.T) {
	root, err := dextest.RepoRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	image, err := Image(root)
	if err != nil {
		t.Fatal(err)
	}
	compose, err := os.ReadFile(filepath.Join(root, ComposeFile))
	if err != nil {
		t.Fatal(err)
	}
	in := regexp.MustCompile(`image: (otel/opentelemetry-collector-contrib:\S+)`).FindStringSubmatch(string(compose))
	if in == nil || in[1] != image {
		t.Fatalf("%s pins %s; %s runs %v: move both together", ImageFile, image, ComposeFile, in)
	}
}

func TestImageFrom(t *testing.T) {
	digest := "@sha256:" + strings.Repeat("a", 64)
	for name, tc := range map[string]struct {
		data string
		ok   bool
	}{
		"pinned, after a comment": {"# why\n\notel/opentelemetry-collector-contrib:0.165.0" + digest + "\n", true},
		"a tag alone":             {"otel/opentelemetry-collector-contrib:0.165.0\n", false},
		"the core build":          {"otel/opentelemetry-collector:0.165.0" + digest, false},
		"two images":              {"otel/opentelemetry-collector-contrib:0.165.0" + digest + "\notel/opentelemetry-collector-contrib:0.166.0" + digest, false},
		"none":                    {"# nothing\n", false},
	} {
		if got, err := imageFrom(tc.data); (err == nil) != tc.ok {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
}

func TestConfig_OneFileASignal(t *testing.T) {
	c := Config(4318, 13133)
	for _, want := range []string{"level: none", "endpoint: 127.0.0.1:4318", "endpoint: 127.0.0.1:13133", "path: /out/traces.jsonl", "path: /out/logs.jsonl", "path: /out/metrics.jsonl"} {
		if !strings.Contains(c, want) {
			t.Errorf("the configuration lacks %q:\n%s", want, c)
		}
	}
	if strings.Contains(c, "\t") || strings.Contains(c, "{") {
		t.Errorf("the configuration is not block-style YAML:\n%s", c)
	}
}

func TestRunArgs(t *testing.T) {
	args := RunArgs("img", "/c.yaml", "/o", "p1", "host:1:2")
	for _, want := range []string{"never", "host", "orkstack.proof=p1", "no-new-privileges", "/c.yaml:/etc/otelcol/config.yaml:ro", "/o:/out"} {
		if !slices.Contains(args, want) {
			t.Errorf("docker %v lacks %s", args, want)
		}
	}
	if i := slices.Index(args, "img"); i < 0 || args[i+1] != "--config=/etc/otelcol/config.yaml" {
		t.Errorf("docker %v does not run the image with its configuration", args)
	}
}
