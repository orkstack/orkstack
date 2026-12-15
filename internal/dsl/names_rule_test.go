package dsl_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

// snakeDoc is a two-task Orkflow whose names are filled in, so each case can
// put one name of one kind out of the rule.
func snakeDoc(name, input, first, second, pool string) string {
	return fmt.Sprintf(`apiVersion: orkstack/v1
kind: Orkflow
name: %s
version: "1"
inputs:
  %s:
    type: string
    default: x
tasks:
  - id: %s
    uses: shell
    pool: %s
    with:
      op: exec
      command: ["sh", "-c", "printf '%%s' '{{ .inputs.%s }}' > /orkstack/out/values.json"]
  - id: %s
    uses: shell
    needs: [%s]
    with:
      op: exec
      command: ["sh", "-c", "echo {{ .tasks.%s.output.x }}"]
`, name, input, first, pool, input, second, first, first)
}

func TestNames_SnakeCaseReadsWithoutIndex(t *testing.T) {
	t.Parallel()
	doc := snakeDoc("nightly_etl", "my_input", "resolve_repo", "build_image", "gpu_a")
	if _, err := dsl.Compile([]byte(doc)); err != nil {
		t.Fatalf("a snake_case Orkflow read as .tasks.resolve_repo and .inputs.my_input must compile: %v", err)
	}
}

func TestNames_AHyphenIsRefusedWithItsSpelling(t *testing.T) {
	t.Parallel()
	cases := []struct {
		kind string
		doc  string
		want string
	}{
		{"orkflow name", snakeDoc("nightly-etl", "my_input", "a", "b", "main"), "nightly_etl"},
		{"task id", `apiVersion: orkstack/v1
kind: Orkflow
name: x
version: "1"
tasks:
  - id: resolve-repo
    uses: shell
    with:
      op: exec
      command: ["true"]
`, "resolve_repo"},
		{"input name", `apiVersion: orkstack/v1
kind: Orkflow
name: x
version: "1"
inputs:
  my-input:
    type: string
    default: x
tasks:
  - id: a
    uses: shell
    with:
      op: exec
      command: ["true"]
`, "my_input"},
		{"pool", snakeDoc("x", "my_input", "a", "b", "gpu-a"), "gpu_a"},
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			_, err := dsl.Compile([]byte(tc.doc))
			if err == nil {
				t.Fatalf("a hyphenated %s compiled", tc.kind)
			}
			if !strings.Contains(err.Error(), "write it "+tc.want) {
				t.Fatalf("the refusal of a hyphenated %s must offer %q: %v", tc.kind, tc.want, err)
			}
		})
	}
}

func TestNames_ACatalogNameWithAHyphenIsRefused(t *testing.T) {
	t.Parallel()
	doc := `apiVersion: orkstack/v1
kind: Orkflow
name: x
version: "1"
tasks:
  - id: a
    uses: my-tool
`
	_, err := dsl.Compile([]byte(doc))
	if err == nil || !strings.Contains(err.Error(), "my_tool") {
		t.Fatalf("uses: my-tool must be refused, offering my_tool: %v", err)
	}
}

// TestNames_APoolEndingInThePinCreationSuffixIsRefused: under snake_case a pool
// may hold "__", so the DSL refuses the one spelling whose channel would be
// another pool's pin-creation channel, as routing does.
func TestNames_APoolEndingInThePinCreationSuffixIsRefused(t *testing.T) {
	doc := "apiVersion: orkstack/v1\nkind: Orkflow\nname: p\nversion: \"1\"\ntasks:\n  - id: a\n    uses: busybox:1.36\n    pool: build__internal_session_creation\n"
	_, err := dsl.Compile([]byte(doc))
	if err == nil || !strings.Contains(err.Error(), "which OrkStack reserves") {
		t.Fatalf("Compile = %v, want the pin-creation refusal", err)
	}
}

// An operator's catalog key written the v0.4.0 way is refused with the snake
// spelling to write, as `uses:` is.
func TestCatalogs_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	_, err := dsl.ParseCatalog([]byte("activities:\n  my-tool: ghcr.io/acme/tool:1\n"))
	if err == nil || !strings.Contains(err.Error(), "write it my_tool") {
		t.Errorf("ParseCatalog = %v, want it to offer my_tool", err)
	}
	_, err = dsl.ParseSourceCatalog([]byte("sources:\n  nats-jetstream: ghcr.io/acme/nats:1\n"))
	if err == nil || !strings.Contains(err.Error(), "write it nats_jetstream") {
		t.Errorf("ParseSourceCatalog = %v, want it to offer nats_jetstream", err)
	}
}

// A label whose op or device-profile name is hyphenated names the snake
// spelling in the reason it is refused, so the Orker's log line (and create's
// interface_error) tells the author what to write.
func TestParseInterfaceLabel_AHyphenatedNameOffersTheSnakeSpelling(t *testing.T) {
	for label, want := range map[string]string{
		`{"schemaVersion":1,"ops":{"get-x":{}}}`:              "write it get_x",
		`{"schemaVersion":1,"devices":{"fast-gpu":"gpu_v1"}}`: "write it fast_gpu",
	} {
		_, err := dsl.ParseInterfaceLabel(label)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseInterfaceLabel(%s) = %v, want it to say %q", label, err, want)
		}
	}
}
