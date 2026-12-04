package dsl

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

// The examples rule (examples/README.md, "Every key has an example"): every
// key an Orkflow may write is written by at least one shipped example, or is
// named below with the reference doc whose YAML recipe writes it. Only the
// Orkflow schema is held here: no event-source document ships as an example
// yet, so its keys are not counted. Examples are examples/*.ork.yaml and
// examples/*/*.ork.yaml; nothing ships deeper.

// keyRecipes are the Orkflow keys no example on the local stack can write,
// each with the doc whose fenced YAML recipe shows it. A key an example uses
// is stale here, and fails.
var keyRecipes = map[string]string{
	// An example is created into whichever namespace its reader names (-n),
	// and a document that names its own refuses any other.
	"namespace": "docs/DSL.md",
	// Another namespace's Orkflow: the local stack holds one namespace.
	"shared_with":             "docs/DSL.md",
	"shared_with[]":           "docs/DSL.md",
	"shared_with[].namespace": "docs/DSL.md",
	"shared_with[].orkflow":   "docs/DSL.md",
	// A callback token is a bearer credential a caller presents over HTTP; an
	// example that runs with no inputs has no caller to give it to.
	"tasks[].await.callback": "docs/DSL.md",
	// Providers, grants and identities need an identity-enforcing deployment.
	"tasks[].credentials":              "docs/DSL.md",
	"tasks[].credentials[]":            "docs/DSL.md",
	"tasks[].credentials[].grant":      "docs/DSL.md",
	"tasks[].credentials[].name":       "docs/DSL.md",
	"tasks[].credentials[].params":     "docs/PROVIDERS.md",
	"tasks[].credentials[].params.*":   "docs/PROVIDERS.md",
	"tasks[].credentials[].path":       "docs/DSL.md",
	"tasks[].credentials[].refresh":    "docs/DSL.md",
	"tasks[].identities":               "docs/DSL.md",
	"tasks[].identities[]":             "docs/DSL.md",
	"tasks[].identities[].audience":    "docs/DSL.md",
	"tasks[].identities[].name":        "docs/DSL.md",
	"tasks[].identities[].refresh":     "docs/DSL.md",
	"tasks[].identities[].ttl_seconds": "docs/DSL.md",
	"tasks[].secrets[].ciphertext":     "docs/DSL.md",
	"tasks[].secrets[].grant":          "docs/DSL.md",
	// Devices and GPUs are an operator's profiles on hardware the local stack
	// does not have.
	"tasks[].devices":       "docs/DSL.md",
	"tasks[].devices[]":     "docs/DSL.md",
	"tasks[].resources.gpu": "docs/DSL.md",
}

// writtenKeyPaths walks one YAML node at path and records every schema path
// it writes with a value: a key whose value is null, or an empty mapping or
// list, writes nothing. A key the schema does not name at its position is
// data (a with: block's keys), and the walk does not descend into it.
func writtenKeyPaths(paths map[string]bool, node *yaml.Node, path string, into map[string]bool) {
	switch node.Kind {
	case yaml.DocumentNode:
		for _, child := range node.Content {
			writtenKeyPaths(paths, child, path, into)
		}
	case yaml.AliasNode:
		writtenKeyPaths(paths, node.Alias, path, into)
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			p := node.Content[i].Value
			if path != "" {
				p = path + "." + p
			}
			if !paths[p] {
				if p = path + ".*"; !paths[p] {
					continue
				}
			}
			value := node.Content[i+1]
			if value.Kind == yaml.AliasNode {
				value = value.Alias
			}
			if isEmptyYAML(value) {
				continue
			}
			into[p] = true
			writtenKeyPaths(paths, value, p, into)
		}
	case yaml.SequenceNode:
		if !paths[path+"[]"] || len(node.Content) == 0 {
			return
		}
		into[path+"[]"] = true
		for _, child := range node.Content {
			writtenKeyPaths(paths, child, path+"[]", into)
		}
	}
}

func isEmptyYAML(node *yaml.Node) bool {
	switch node.Kind {
	case yaml.ScalarNode:
		return node.Tag == "!!null"
	case yaml.MappingNode, yaml.SequenceNode:
		return len(node.Content) == 0
	}
	return false
}

// parseYAMLDocuments is every YAML document in source.
func parseYAMLDocuments(source []byte) ([]*yaml.Node, error) {
	var out []*yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(source))
	for {
		var doc yaml.Node
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			return nil, err
		}
		out = append(out, &doc)
	}
}

// yamlRootValue is the value of key in a document's root mapping, or nil.
func yamlRootValue(node *yaml.Node, key string) *yaml.Node {
	if node.Kind == yaml.DocumentNode && len(node.Content) == 1 {
		node = node.Content[0]
	}
	if node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

// recipeBlockPaths records the schema paths one recipe block writes. A block
// is a whole Orkflow (apiVersion and kind: Orkflow; another kind writes no
// Orkflow key), a fragment of the document's root (it has tasks:, or only
// root keys and no id or uses), a list of tasks, or one task.
func recipeBlockPaths(paths map[string]bool, doc *yaml.Node, into map[string]bool) {
	root := doc
	if root.Kind == yaml.DocumentNode && len(root.Content) == 1 {
		root = root.Content[0]
	}
	switch {
	case root.Kind == yaml.SequenceNode:
		writtenKeyPaths(paths, root, "tasks", into)
	case root.Kind != yaml.MappingNode:
	case yamlRootValue(root, "apiVersion") != nil || yamlRootValue(root, "kind") != nil:
		if kind := yamlRootValue(root, "kind"); kind != nil && kind.Value == "Orkflow" {
			writtenKeyPaths(paths, root, "", into)
		}
	case yamlRootValue(root, "tasks") != nil:
		writtenKeyPaths(paths, root, "", into)
	case yamlRootValue(root, "id") == nil && yamlRootValue(root, "uses") == nil && allRootKeys(paths, root):
		writtenKeyPaths(paths, root, "", into)
	default:
		writtenKeyPaths(paths, root, "tasks[]", into)
	}
}

// allRootKeys reports whether every key of a mapping is a key of the
// document's root, so a fragment such as `timeout:` is the root's and one
// such as `secrets:` a task's.
func allRootKeys(paths map[string]bool, node *yaml.Node) bool {
	for i := 0; i+1 < len(node.Content); i += 2 {
		if !paths[node.Content[i].Value] {
			return false
		}
	}
	return true
}

// recipePaths is every schema path a doc's ```yaml blocks write. A block that
// is not YAML fails, naming its line: a recipe a reader copies must parse.
func recipePaths(t *testing.T, paths map[string]bool, doc string) map[string]bool {
	t.Helper()
	source, err := os.ReadFile(filepath.Join("..", "..", doc))
	if err != nil {
		t.Fatal(err)
	}
	into := map[string]bool{}
	var block bytes.Buffer
	inBlock, line, start := false, 0, 0
	scanner := bufio.NewScanner(bytes.NewReader(source))
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		line++
		text := scanner.Text()
		trimmed := strings.TrimSpace(text)
		switch {
		case !inBlock && trimmed == "```yaml":
			inBlock, start = true, line
			block.Reset()
		case inBlock && trimmed == "```":
			inBlock = false
			docs, err := parseYAMLDocuments(block.Bytes())
			if err != nil {
				t.Fatalf("%s:%d: the yaml block does not parse: %v", doc, start, err)
			}
			for _, node := range docs {
				recipeBlockPaths(paths, node, into)
			}
		case inBlock:
			block.WriteString(text + "\n")
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return into
}

// shippedOrkflowFiles is every Orkflow document file under examples/, one
// level deep.
func shippedOrkflowFiles(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, pattern := range []string{"*.ork.yaml", filepath.Join("*", "*.ork.yaml")} {
		matches, err := filepath.Glob(filepath.Join("..", "..", "examples", pattern))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, matches...)
	}
	if len(out) == 0 {
		t.Fatal("no examples found")
	}
	sort.Strings(out)
	return out
}

// TestExamples_UseEveryDSLKey: every Orkflow key is written by a shipped
// example, or keyRecipes names a doc whose YAML recipe writes it.
func TestExamples_UseEveryDSLKey(t *testing.T) {
	b, _ := buildOrkflowSchema() // the reflected paths are all this needs
	if b.err != nil {
		t.Fatal(b.err)
	}
	used := map[string]bool{}
	for _, path := range shippedOrkflowFiles(t) {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		docs, err := parseYAMLDocuments(source)
		if err != nil {
			t.Fatalf("%s does not parse: %v", path, err)
		}
		for _, doc := range docs {
			if kind := yamlRootValue(doc, "kind"); kind == nil || kind.Value != "Orkflow" {
				continue
			}
			writtenKeyPaths(b.paths, doc, "", used)
		}
	}
	keys := make([]string, 0, len(keyRecipes))
	for path := range keyRecipes {
		keys = append(keys, path)
	}
	sort.Strings(keys)
	recipes := map[string]map[string]bool{}
	for _, path := range keys {
		doc := keyRecipes[path]
		if !b.paths[path] {
			t.Errorf("keyRecipes names %s, which is no Orkflow key", path)
			continue
		}
		if used[path] {
			t.Errorf("keyRecipes names %s, which an example now writes: remove it", path)
		}
		if recipes[doc] == nil {
			recipes[doc] = recipePaths(t, b.paths, doc)
		}
		if !recipes[doc][path] {
			t.Errorf("keyRecipes points %s at %s, whose YAML blocks never write it", path, doc)
		}
	}
	var missing []string
	for path := range b.paths {
		if !used[path] && keyRecipes[path] == "" {
			missing = append(missing, path)
		}
	}
	sort.Strings(missing)
	for _, path := range missing {
		t.Errorf("no example writes %s: add it to an example, or name the doc whose recipe shows it in keyRecipes", path)
	}
}

// TestWrittenKeyPaths_CountsOnlyWrittenSchemaKeys holds the walker the test
// above relies on: only a schema key with a value counts, data is not walked,
// and a recipe block counts where it belongs.
func TestWrittenKeyPaths_CountsOnlyWrittenSchemaKeys(t *testing.T) {
	paths := map[string]bool{
		"name": true, "labels": true, "labels.*": true, "tasks": true, "tasks[]": true,
		"tasks[].id": true, "tasks[].with": true, "tasks[].devices": true, "tasks[].devices[]": true,
		"tasks[].timeout": true, "timeout": true,
	}
	tests := []struct {
		name   string
		doc    string
		recipe bool
		want   []string
	}{
		{name: "a document", doc: "name: a\nlabels:\n  team: x\n", want: []string{"labels", "labels.*", "name"}},
		{name: "empty values write nothing", doc: "labels: {}\ntasks:\n  - id: a\n    devices: []\n    timeout: null\n",
			want: []string{"tasks", "tasks[]", "tasks[].id"}},
		{name: "data is not walked", doc: "tasks:\n  - id: a\n    with:\n      timeout: 1\n",
			want: []string{"tasks", "tasks[]", "tasks[].id", "tasks[].with"}},
		{name: "an alias", doc: "x: &t {id: a}\ntasks:\n  - *t\n", want: []string{"tasks", "tasks[]", "tasks[].id"}},
		{name: "a recipe task", doc: "id: a\ntimeout: 1s\n", recipe: true, want: []string{"tasks[].id", "tasks[].timeout"}},
		{name: "a recipe root fragment", doc: "timeout: 1s\n", recipe: true, want: []string{"timeout"}},
		{name: "a recipe task list", doc: "- id: a\n", recipe: true, want: []string{"tasks[]", "tasks[].id"}},
		{name: "a recipe task fragment", doc: "devices:\n  - gpu\n", recipe: true, want: []string{"tasks[].devices", "tasks[].devices[]"}},
		{name: "a recipe of another kind", doc: "apiVersion: orkstack/v1\nkind: Automation\nname: a\n", recipe: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docs, err := parseYAMLDocuments([]byte(tt.doc))
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]bool{}
			for _, doc := range docs {
				if tt.recipe {
					recipeBlockPaths(paths, doc, got)
				} else {
					writtenKeyPaths(paths, doc, "", got)
				}
			}
			keys := []string{}
			for k := range got {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			want := tt.want
			if want == nil {
				want = []string{}
			}
			if !reflect.DeepEqual(keys, want) {
				t.Fatalf("paths = %v, want %v", keys, want)
			}
		})
	}
	if _, err := parseYAMLDocuments([]byte("a: 1\n---\nb: [\n")); err == nil {
		t.Fatal(fmt.Errorf("a second document that does not parse was not an error"))
	}
}
