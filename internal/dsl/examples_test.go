package dsl_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/automation"
	"github.com/orkstack/orkstack/internal/dsl"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The example conventions (examples/README.md): every example
// this repository ships is documentation, so its comment header, its index
// entries and the guide it cites are held to rules a reader can rely on.

const (
	examplesDir = "../../examples"
	guidePath   = "../../docs/ORKFLOW_PATTERNS.md"
	readmePath  = "../../examples/README.md"
)

// guideSections are docs/ORKFLOW_PATTERNS.md's `## ` headings, in order. An
// example's pattern line cites one of them by its exact text.
var guideSections = []string{
	"The rule: the platform moves data, tasks compute",
	"jq, a template, or your own image",
	"Decide in a task, branch on its value",
	"Branch and re-join",
	"Batch transforms into one prepare task",
	"Pass values as data, never as code",
	"Environment variables are configuration",
	"Hand a task a secret",
	"Cache only what you assert is reusable",
	"Pin moving inputs: resolve, then use the commit",
	"Side effects are at-least-once",
	"A non-2xx answer is data",
	"Undo what was done: failure handlers and sagas",
	"Repeat without loops",
	"Wait for a person or a system",
	"Share a working tree: pins",
	"Bound a run's time",
	"Keep finished runs only as long as you need them",
	"Resume what failed",
	"Read the run a task belongs to",
	"One at a time",
	"Reuse a block with declared outputs",
	"When to write your own image",
	"Declare what surrounds your Orkflows",
	"Start a run per message",
	"Plan before you run",
	"Examples index",
}

const (
	orkflowFirstLine    = "# OrkStack orkflow DSL"
	automationFirstLine = "# OrkStack automation document (docs/AUTOMATION.md)"
)

var (
	patternLine = regexp.MustCompile(`^# Pattern: docs/ORKFLOW_PATTERNS\.md, "([^"]+)"$`)
	planPrefix  = "orkctl run plan -f "
	planFlags   = map[string]bool{
		"-i": true, "-o": true, "--assume-failed": true,
		"--assert-runs": true, "--assert-skipped": true,
	}
)

func orkflowExamples(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(examplesDir, "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples: %v (%d found)", err, len(paths))
	}
	sort.Strings(paths)
	return paths
}

// customImageRecipe is the one shipped Orkflow that is not an example of the
// gallery: it runs images a reader builds, so it lives beside their build, and
// the rules about what an example asks of a reader do not hold it.
const customImageRecipe = "../../examples/custom-image/custom-image.ork.yaml"

// shippedOrkflows is every Orkflow a reader is pointed at, sorted by file name:
// the gallery's and the recipe.
func shippedOrkflows(t *testing.T) []string {
	t.Helper()
	paths := append(orkflowExamples(t), customImageRecipe)
	sort.Slice(paths, func(i, j int) bool { return filepath.Base(paths[i]) < filepath.Base(paths[j]) })
	return paths
}

// orkflowFixtures are the Orkflows only this repository's tests read
// (testdata/orkflows/). No reader is pointed at them, so the rules about an
// example's header, index, network and cache do not hold them; the rules about
// what compiles and what an image accepts do.
func orkflowFixtures(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "orkflows", "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob fixtures: %v (%d found)", err, len(paths))
	}
	sort.Strings(paths)
	return paths
}

// examplesAndFixtures is every Orkflow this repository keeps.
func examplesAndFixtures(t *testing.T) []string {
	t.Helper()
	return append(shippedOrkflows(t), orkflowFixtures(t)...)
}

// eventSourceExamples are the shipped event-source documents,
// examples/*.source.yaml: each binds an example Orkflow beside it, and is
// proven end to end by TestIntegration_OrdersEventSourceExample (cmd/orkctl).
func eventSourceExamples(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(examplesDir, "*.source.yaml"))
	must.OK(t, err)
	sort.Strings(paths)
	return paths
}

// TestExamples_EventSourcesBindAnExample: each shipped event source parses as
// `orkctl event-source create --file` reads it, binds an example Orkflow by its
// name, and maps only inputs that Orkflow declares, so the Orkflow still runs
// alone, from its defaults.
func TestExamples_EventSourcesBindAnExample(t *testing.T) {
	sources := eventSourceExamples(t)
	if len(sources) == 0 {
		t.Fatal("no examples/*.source.yaml: the shipped event source is gone")
	}
	flows := map[string]*orkstackv1.Orkflow{}
	for _, path := range orkflowExamples(t) {
		wf, err := dsl.CompileFile(path)
		must.OKf(t, err, "%s", path)
		flows[wf.GetName()] = wf
	}
	for _, path := range sources {
		raw, err := os.ReadFile(path)
		must.OK(t, err)
		doc, err := automation.ParseEventSourceFile(raw)
		must.OKf(t, err, "%s", path)
		src := doc.Source
		wf, ok := flows[src.GetOrkflowName()]
		if !ok {
			t.Errorf("%s binds the Orkflow %q, which no example declares", filepath.Base(path), src.GetOrkflowName())
			continue
		}
		if want := src.GetOrkflowName() + ".source.yaml"; filepath.Base(path) != want {
			t.Errorf("%s binds %s; an event source lies beside its Orkflow, as %s", filepath.Base(path), src.GetOrkflowName(), want)
		}
		inputs := wf.GetInputs().GetFields()
		for input := range src.GetMap() {
			if _, declared := inputs[input]; !declared {
				t.Errorf("%s maps the input %q, which %s does not declare", filepath.Base(path), input, wf.GetName())
			}
		}
		// Every input has a default, so the Orkflow runs with no inputs and
		// the source's mapping only ever overrides one.
		for input, spec := range inputs {
			if _, ok := spec.GetStructValue().GetFields()["default"]; !ok {
				t.Errorf("%s's input %q has no default: its example would not run with no inputs", wf.GetName(), input)
			}
		}
	}
}

func automationExamples(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(examplesDir, "automation", "*.ork.yaml"))
	must.OK(t, err)
	sort.Strings(paths)
	return paths
}

// imageDirs are the example image build contexts, examples/custom-image*/.
func imageDirs(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(examplesDir, "custom-image*"))
	must.OK(t, err)
	var dirs []string
	for _, p := range paths {
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			dirs = append(dirs, p)
		}
	}
	sort.Strings(dirs)
	return dirs
}

// recipeDirs are the examples that are a recipe of the stack's own
// configuration, not an Orkflow: a directory whose README.md gives the steps,
// each orkctl command of which TestExamples_RecipesNameRealCommands holds to
// docs/CLI.md.
var recipeDirs = []string{"attested-orker"}

// TestExamples_RecipesNameRealCommands: every orkctl command a recipe's
// README.md runs is one docs/CLI.md documents, so a renamed command fails here
// and not on a reader's terminal.
func TestExamples_RecipesNameRealCommands(t *testing.T) {
	cli, err := os.ReadFile("../../docs/CLI.md")
	must.OK(t, err)
	commands := map[string]bool{}
	for _, line := range strings.Split(string(cli), "\n") {
		if name, ok := strings.CutPrefix(line, "## `orkctl "); ok {
			commands[strings.TrimSuffix(name, "`")] = true
		}
	}
	invocation := regexp.MustCompile(`(?m)^(?:[A-Z_]+=\S+ )*orkctl ((?:[a-z][a-z-]* ?)+)`)
	for _, dir := range recipeDirs {
		raw, err := os.ReadFile(filepath.Join(examplesDir, dir, "README.md"))
		must.OK(t, err)
		found := 0
		for _, m := range invocation.FindAllStringSubmatch(string(raw), -1) {
			words := strings.Fields(m[1])
			// The longest prefix of the words that names a command.
			named := ""
			for i := len(words); i > 0; i-- {
				if candidate := strings.Join(words[:i], " "); commands[candidate] {
					named = candidate
					break
				}
			}
			// A group's word after it is a subcommand it lacks, never an argument.
			for command := range commands {
				if named != "" && strings.HasPrefix(command, named+" ") {
					named = ""
					break
				}
			}
			if named == "" {
				t.Errorf("examples/%s/README.md runs `orkctl %s`, which docs/CLI.md documents no command of", dir, strings.TrimSpace(m[1]))
				continue
			}
			found++
		}
		if found == 0 {
			t.Errorf("examples/%s/README.md runs no orkctl command", dir)
		}
	}
}

// header is a document's leading comment block, one line per entry.
func header(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	must.OK(t, err)
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		if !strings.HasPrefix(scanner.Text(), "#") {
			break
		}
		lines = append(lines, scanner.Text())
	}
	return lines
}

// planLineArgs is cmd/orkctl's tokenizer for a documented plan line
// (TestExamples_DocumentedPlansHold runs the lines through it): words split on spaces outside single quotes,
// the quotes stripped, and an unbalanced quote or a double quote outside
// single quotes refused. It is repeated here because a test cannot import
// package main; TestPlanLineArgs there holds the behaviour.
func planLineArgs(line string) ([]string, error) {
	var args []string
	var word strings.Builder
	inWord, quoted := false, false
	for _, r := range line {
		switch {
		case quoted && r == '\'':
			quoted = false
		case quoted:
			word.WriteRune(r)
		case r == '\'':
			quoted, inWord = true, true
		case r == '"':
			return nil, errors.New(`a double quote outside single quotes`)
		case r == ' ':
			if inWord {
				args = append(args, word.String())
				word.Reset()
				inWord = false
			}
		default:
			word.WriteRune(r)
			inWord = true
		}
	}
	if quoted {
		return nil, errors.New("an unbalanced single quote")
	}
	if inWord {
		args = append(args, word.String())
	}
	return args, nil
}

func hasDecision(wf *orkstackv1.Orkflow) bool {
	for _, task := range wf.GetTasks() {
		if task.GetCondition() != "" || task.GetAwait() != nil ||
			task.GetJoin() != orkstackv1.JoinPolicy_JOIN_POLICY_UNSPECIFIED {
			return true
		}
	}
	return false
}

func TestExamples_HeadersFollowTheConvention(t *testing.T) {
	sections := map[string]bool{}
	for _, s := range guideSections {
		sections[s] = true
	}
	check := func(t *testing.T, path, firstLine string, wf *orkstackv1.Orkflow) {
		lines := header(t, path)
		if len(lines) == 0 || lines[0] != firstLine {
			t.Fatalf("line 1 = %q, want %q", strings.Join(lines[:min(1, len(lines))], ""), firstLine)
		}
		patterns, plans := 0, 0
		for _, line := range lines {
			if strings.HasPrefix(line, "# Pattern:") {
				match := patternLine.FindStringSubmatch(line)
				if match == nil {
					t.Errorf("pattern line %q is not `# Pattern: docs/ORKFLOW_PATTERNS.md, \"<title>\"`", line)
					continue
				}
				if !sections[match[1]] {
					t.Errorf("pattern line cites %q, which is no section of docs/ORKFLOW_PATTERNS.md", match[1])
				}
				patterns++
			}
			text := strings.TrimSpace(strings.TrimPrefix(line, "#"))
			if !strings.HasPrefix(text, "orkctl run plan") {
				continue
			}
			plans++
			if !strings.HasPrefix(line, "#   "+planPrefix) {
				t.Errorf("plan line %q is not `#   %s…`", line, planPrefix)
				continue
			}
			args, err := planLineArgs(text)
			if err != nil {
				t.Errorf("plan line %q: %v", line, err)
				continue
			}
			if want := "examples/" + filepath.Base(path); len(args) < 5 || args[4] != want {
				t.Errorf("plan line %q does not plan its own file %s", line, want)
				continue
			}
			asserts := 0
			rest := args[5:]
			for i := 0; i < len(rest); i += 2 {
				if !planFlags[rest[i]] || i+1 >= len(rest) {
					t.Errorf("plan line %q: argument %q is not one of -i, -o, --assume-failed, --assert-runs, --assert-skipped with a value", line, rest[i])
					break
				}
				if rest[i] == "--assert-runs" || rest[i] == "--assert-skipped" {
					asserts++
				}
			}
			if asserts == 0 {
				t.Errorf("plan line %q asserts nothing: want at least one --assert-runs or --assert-skipped", line)
			}
		}
		if patterns == 0 {
			t.Errorf("no pattern line")
		}
		if wf != nil && hasDecision(wf) && plans == 0 {
			t.Errorf("a condition, join or await, and no plan line")
		}
	}
	for _, path := range shippedOrkflows(t) {
		t.Run(filepath.Base(path), func(t *testing.T) {
			wf, err := dsl.CompileFile(path)
			must.OK(t, err)
			check(t, path, orkflowFirstLine, wf)
		})
	}
	for _, path := range automationExamples(t) {
		t.Run("automation/"+filepath.Base(path), func(t *testing.T) {
			check(t, path, automationFirstLine, nil)
		})
	}
}

var (
	markdownLink = regexp.MustCompile(`\]\(([^)#\s]+)(?:#[^)]*)?\)`)
	examplesPath = regexp.MustCompile("`(examples/[A-Za-z0-9][A-Za-z0-9._/-]*)")
)

// tableLinks is every link target in the markdown table under heading,
// resolved against the document's directory and made relative to the
// repository root ("examples/x.ork.yaml", "examples/custom-image/").
func tableLinks(t *testing.T, doc, heading string) []string {
	t.Helper()
	raw, err := os.ReadFile(doc)
	must.OK(t, err)
	in := false
	var links []string
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "## ") {
			in = strings.TrimPrefix(line, "## ") == heading
			continue
		}
		if !in || !strings.HasPrefix(line, "|") {
			continue
		}
		for _, m := range markdownLink.FindAllStringSubmatch(line, -1) {
			links = append(links, repoRelative(t, doc, m[1]))
		}
	}
	if len(links) == 0 {
		t.Fatalf("%s has no table of links under ## %s", doc, heading)
	}
	sort.Strings(links)
	return links
}

func repoRelative(t *testing.T, doc, target string) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	must.OK(t, err)
	abs, err := filepath.Abs(filepath.Join(filepath.Dir(doc), target))
	must.OK(t, err)
	rel, err := filepath.Rel(root, abs)
	must.OK(t, err)
	rel = filepath.ToSlash(rel)
	if strings.HasSuffix(target, "/") {
		rel += "/"
	}
	return rel
}

func TestExamples_AreIndexed(t *testing.T) {
	var want []string
	for _, p := range orkflowExamples(t) {
		want = append(want, "examples/"+filepath.Base(p))
	}
	for _, p := range automationExamples(t) {
		want = append(want, "examples/automation/"+filepath.Base(p))
	}
	for _, p := range eventSourceExamples(t) {
		want = append(want, "examples/"+filepath.Base(p))
	}
	for _, d := range imageDirs(t) {
		want = append(want, "examples/"+filepath.Base(d)+"/")
	}
	for _, d := range recipeDirs {
		want = append(want, "examples/"+d+"/")
	}
	sort.Strings(want)

	if got := tableLinks(t, readmePath, "The table"); !reflect.DeepEqual(got, want) {
		t.Errorf("examples/README.md's table indexes\n%v\nwant every example\n%v", got, want)
	}
	if got := tableLinks(t, guidePath, "Examples index"); !reflect.DeepEqual(got, want) {
		t.Errorf("docs/ORKFLOW_PATTERNS.md's Examples index indexes\n%v\nwant every example\n%v", got, want)
	}

	// Every examples/… path either document cites exists: link targets
	// resolve against the document, a `examples/…` code span against the
	// repository root.
	for _, doc := range []string{readmePath, guidePath} {
		raw, err := os.ReadFile(doc)
		must.OK(t, err)
		var cited []string
		for _, m := range markdownLink.FindAllStringSubmatch(string(raw), -1) {
			if strings.HasPrefix(m[1], "http://") || strings.HasPrefix(m[1], "https://") {
				continue
			}
			cited = append(cited, repoRelative(t, doc, m[1]))
		}
		for _, m := range examplesPath.FindAllStringSubmatch(string(raw), -1) {
			cited = append(cited, m[1])
		}
		for _, c := range cited {
			if _, err := os.Stat(filepath.Join("../..", c)); err != nil {
				t.Errorf("%s cites %s, which does not exist", doc, c)
			}
		}
	}

	// Every file under examples/ is indexed, inside an indexed directory, or
	// examples/README.md itself. A new examples/foo.yaml or a loose file in
	// an unindexed directory fails here, not on a reader's missing link.
	indexed := map[string]bool{}
	for _, w := range want {
		indexed[w] = true
	}
	err := filepath.WalkDir(filepath.Join("..", "..", "examples"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(filepath.Join("..", ".."), path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "examples/README.md" || indexed[rel] {
			return nil
		}
		for prefix := range indexed {
			if strings.HasSuffix(prefix, "/") && strings.HasPrefix(rel, prefix) {
				return nil
			}
		}
		t.Errorf("%s is not indexed: add it to examples/README.md's table (and docs/ORKFLOW_PATTERNS.md's Examples index)", rel)
		return nil
	})
	must.OK(t, err)
}

// An example of the gallery asks nothing of a reader: they apply it, submit it
// with no inputs, and see its stated result (examples/README.md, "What these
// are"). composesFirst is the only exception among them, and each one's header
// and both examples tables state what it asks. customImageRecipe is the other
// stated exception, and it is not in the gallery at all.
var (
	// composesFirst names each example that composes a block a reader must
	// store first, and that block.
	composesFirst = map[string]string{
		"approval-gate":      "notify-block",
		"hand-off-artifacts": "checksum-block",
		"order-saga":         "notify-block",
	}
	// startedByAParent names each block that takes a file, and the example
	// that composes it. An input of `type: artifact` has no default and no
	// client may supply one (ARTIFACT_INPUT_UNSUPPORTED), so a reader runs
	// such a block only through its composer, and both tables say so.
	startedByAParent = map[string]string{"checksum-block": "hand-off-artifacts"}
	// defaultHosts are the only hosts an example may name.
	defaultHosts = map[string]bool{"httpbin.org": true, "github.com": true}
)

// exampleURLs collects every http(s) URL held in a value: an input's default.
func exampleURLs(t *testing.T, value *structpb.Value, into map[string]bool) {
	t.Helper()
	switch kind := value.GetKind().(type) {
	case *structpb.Value_StringValue:
		if !strings.HasPrefix(kind.StringValue, "http://") && !strings.HasPrefix(kind.StringValue, "https://") {
			return
		}
		parsed, err := url.Parse(kind.StringValue)
		if err != nil {
			t.Errorf("default %q is not a URL: %v", kind.StringValue, err)
			return
		}
		into[parsed.Host] = true
	case *structpb.Value_ListValue:
		for _, item := range kind.ListValue.GetValues() {
			exampleURLs(t, item, into)
		}
	case *structpb.Value_StructValue:
		for _, field := range kind.StructValue.GetFields() {
			exampleURLs(t, field, into)
		}
	}
}

// needsTheStack names each example that needs what the local stack (`make
// up`, the quickstart) sets up beyond an Orker, and what that is.
var needsTheStack = map[string]string{
	"secret-on-memory": "the local stack's `EXAMPLE_SECRET`",
	"encrypted-run":    "`make up` with `IDENTITY=1` (the default) or the quickstart, and the `encrypted` namespace",
	// The provider examples read what the stack seeds at Moto and Vault,
	// through the grants of the namespace providers.
	"secrets-from-aws":   providersNeed,
	"aws-credentials":    providersNeed,
	"secrets-from-vault": providersNeed,
	"vault-credentials":  providersNeed,
	// The one example that asks a step of its reader: a ciphertext is bound
	// to a key Moto makes anew at every start.
	"secrets-from-kms": "`make up` with `IDENTITY=1` (the default) or the quickstart, the `providers` namespace, and a ciphertext you make (its header)",
}

// providersNeed is what the provider examples need: the stack's providers and
// the namespace examples/automation/providers.ork.yaml declares.
const providersNeed = "`make up` with `IDENTITY=1` (the default) or the quickstart, and the `providers` namespace"

// exampleNeeds is what a reader needs for a compiled example, in the words both
// examples tables use.
func exampleNeeds(name string, hosts map[string]bool) string {
	var needs []string
	if what, ok := needsTheStack[name]; ok {
		needs = append(needs, what)
	}
	if parent, ok := startedByAParent[name]; ok {
		needs = append(needs, fmt.Sprintf("run through `%s`", parent))
	}
	if block, ok := composesFirst[name]; ok {
		needs = append(needs, fmt.Sprintf("`%s` created first", block))

	}
	var sorted []string
	for host := range hosts {
		sorted = append(sorted, "`"+host+"`")
	}
	sort.Strings(sorted)
	if len(sorted) > 0 {
		needs = append(needs, "internet access to "+strings.Join(sorted, " and "))
	}
	if len(needs) == 0 {
		return "nothing"
	}
	return strings.Join(needs, "; ")
}

// needsColumn reads a table's last column, keyed by the name its first column
// links. A document may hold other tables: only rows linking a name count.
func needsColumn(t *testing.T, path string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(path)
	must.OK(t, err)
	cells := map[string]string{}
	row := regexp.MustCompile(`^\| \[([a-z0-9-]+)\]\([^)]*\) \|.*\| ([^|]+) \|$`)
	for _, line := range strings.Split(string(raw), "\n") {
		if m := row.FindStringSubmatch(line); m != nil {
			cells[m[1]] = m[2]
		}
	}
	return cells
}

// TestExamples_AskNothingOfAReader is the guard on that rule: it refuses an
// input with no default, a secret, an endpoint only a reader could supply, a
// person on the default path, an image a reader must build, and any exception
// that is not named above or not stated where a reader looks.
// The shape of the document this test reads is also read by the site
// repository's tests (their twin of this check): a change to it is a change to
// a contract with them.
func TestExamples_AskNothingOfAReader(t *testing.T) {
	const sitePath = "../../site/content/examples.md"
	readmeNeeds, siteNeeds := needsColumn(t, readmePath), needsColumn(t, sitePath)
	readme, err := os.ReadFile(readmePath)
	must.OK(t, err)
	site, err := os.ReadFile(sitePath)
	must.OK(t, err)
	composing, pinned := map[string]string{}, false
	for _, path := range orkflowExamples(t) {
		file := filepath.Base(path)
		wf, err := dsl.CompileFile(path)
		must.OKf(t, err, "%s", file)
		name := wf.GetName()

		hosts := map[string]bool{}
		for input, decl := range wf.GetInputs().GetFields() {
			read := dsl.ReadInput(decl)
			if read.Type == "artifact" && startedByAParent[name] != "" {
				continue // a file only its composer hands it
			}
			if read.Default == nil {
				t.Errorf("%s: input %s has no default, so a run with no inputs cannot render it", file, input)
				continue
			}
			exampleURLs(t, read.Default, hosts)
		}

		for _, task := range wf.GetTasks() {
			id := task.GetId()
			exampleURLs(t, structpb.NewStructValue(task.GetWith()), hosts)
			for _, secret := range task.GetSecrets() {
				// The secrets a reader is given: the local stack starts its
				// Orker with EXAMPLE_SECRET, and seeds what a grant of its
				// namespace reads at a provider, and says so in Needs.
				given := strings.HasPrefix(secret.GetSource(), "env:EXAMPLE_") || secret.GetGrant() != ""
				if needsTheStack[name] == "" || !given {
					t.Errorf("%s: task %s mounts the secret %s, which a reader would have to supply", file, id, secret.GetName())
				}
			}
			if task.GetAwait() != nil && task.GetCondition() == "" {
				t.Errorf("%s: task %s always waits for a person; its default path must not", file, id)
			}
			if task.GetPin() != "" {
				pinned = true
			}
			if ref := task.GetOrkflow(); ref != nil {
				composing[name] = ref.GetName()
				continue
			}
			if strings.ContainsAny(task.GetUses(), "/:") {
				t.Errorf("%s: task %s names the image %s, which a reader would have to build; that is a recipe, beside its build", file, id, task.GetUses())
			}
		}
		for host := range hosts {
			if !defaultHosts[host] {
				t.Errorf("%s: it names a URL on %s, which is not one of the hosts a reader can count on", file, host)
			}
		}

		want := exampleNeeds(name, hosts)
		if got := readmeNeeds[name]; got != want {
			t.Errorf("examples/README.md says %s needs %q, want %q", name, got, want)
		}
		if got := siteNeeds[name]; got != want {
			t.Errorf("site/content/examples.md says %s needs %q, want %q", name, got, want)
		}

		// A composing example states the two commands wherever a reader
		// meets it: its header, its description (the gallery's card) and the
		// section both tables point to.
		if block, ok := composesFirst[name]; ok {
			source, err := os.ReadFile(path)
			must.OK(t, err)
			for _, command := range []string{"orkctl orkflow create examples/" + block + ".ork.yaml", "orkctl orkflow create examples/" + file} {
				if !bytes.Contains(source, []byte("#   "+command+"\n")) {
					t.Errorf("%s: the header does not state %q", file, command)
				}
				if !strings.Contains(wf.GetDescription(), command) {
					t.Errorf("%s: the description does not state %q", file, command)
				}
				if !bytes.Contains(readme, []byte(command)) {
					t.Errorf("examples/README.md does not state %q", command)
				}
				if !bytes.Contains(site, []byte(command)) {
					t.Errorf("site/content/examples.md does not state %q", command)
				}
			}
		}
	}
	if !reflect.DeepEqual(composing, composesFirst) {
		t.Errorf("the examples that compose a block are %v, want exactly the named exceptions %v", composing, composesFirst)
	}
	for block, parent := range startedByAParent {
		if composing[parent] != block {
			t.Errorf("%s is named as the example that runs %s, but it composes %q", parent, block, composing[parent])
		}
	}

	// The recipe states its steps in its own header, and the docs that teach
	// building an image link it, because the gallery no longer shows it.
	recipe, err := os.ReadFile(customImageRecipe)
	must.OKf(t, err, "the custom-image recipe")
	for _, step := range []string{
		"THIS IS A RECIPE",
		"an orkctl on your own machine",
		"orkctl activity build examples/custom-image --tag 127.0.0.1:5002/orkstack-examples/custom-image:dev",
		"orkctl activity build examples/custom-image-shell --tag 127.0.0.1:5002/orkstack-examples/custom-image-shell:dev",
		"orkctl orkflow create examples/custom-image/custom-image.ork.yaml",
	} {
		if !bytes.Contains(recipe, []byte(step)) {
			t.Errorf("the custom-image recipe's header does not state %q", step)
		}
	}
	for _, doc := range []string{
		readmePath, guidePath, sitePath,
		"../../docs/ACTIVITY_IMAGES.md",
		"../../examples/custom-image/README.md",
		"../../examples/custom-image-shell/README.md",
		"../../site/content/how-to/build-an-activity-image.md",
		"../../site/content/tutorials/first-activity.md",
	} {
		raw, err := os.ReadFile(doc)
		must.OK(t, err)
		if !bytes.Contains(raw, []byte("custom-image/custom-image.ork.yaml")) {
			t.Errorf("%s teaches building an image and does not link the recipe", doc)
		}
	}

	// A pinned example runs on the quickstart and on `make up` only because
	// each makes its Orker a pin host.
	if !pinned {
		t.Fatal("no example declares a pin; the pin host rule checked nothing")
	}
	for path, setting := range map[string]string{
		"../../compose.yaml":     `ORK_ORKER_MAX_PINS: "1"`,
		"../../scripts/stack.sh": "max_concurrent: 1",
	} {
		raw, err := os.ReadFile(path)
		must.OK(t, err)
		if !bytes.Contains(raw, []byte(setting)) {
			t.Errorf("%s does not make its Orker a pin host (%s), so a pinned example is refused there", path, setting)
		}
	}
}

func TestExamples_ComputeTasksDeclareNoNetwork(t *testing.T) {
	compute := map[string]bool{"json": true, "template": true, "file": true}
	for _, path := range shippedOrkflows(t) {
		wf, err := dsl.CompileFile(path)
		must.OK(t, err)
		for _, task := range wf.GetTasks() {
			if compute[task.GetUses()] && task.GetNetwork() != orkstackv1.NetworkMode_NETWORK_MODE_NONE {
				t.Errorf("%s: task %q uses %s and does not set network: none", filepath.Base(path), task.GetId(), task.GetUses())
			}
		}
	}
}

func TestExamples_CachedTasksSetATTLAndMountNoSecret(t *testing.T) {
	cached := 0
	for _, path := range shippedOrkflows(t) {
		wf, err := dsl.CompileFile(path)
		must.OK(t, err)
		for _, task := range wf.GetTasks() {
			if task.GetCache() == nil {
				continue
			}
			cached++
			if task.GetCache().GetTtlSeconds() <= 0 {
				t.Errorf("%s: cached task %q sets no ttl_seconds", filepath.Base(path), task.GetId())
			}
			if len(task.GetSecrets()) > 0 {
				t.Errorf("%s: cached task %q mounts a secret", filepath.Base(path), task.GetId())
			}
		}
	}
	if cached == 0 {
		t.Fatal("no example caches a task; the rule checked nothing")
	}
}

// userFacingDocs are the documents a reader of the examples reads: every
// example file, the examples index, the image READMEs and the guide.
func userFacingDocs(t *testing.T) []string {
	t.Helper()
	docs := append(shippedOrkflows(t), automationExamples(t)...)
	docs = append(docs, readmePath, guidePath)
	for _, d := range imageDirs(t) {
		docs = append(docs, filepath.Join(d, "README.md"))
	}
	return docs
}

func TestExamples_UseUserFacingVocabulary(t *testing.T) {
	internalWord := regexp.MustCompile(`(?i)\b(queues?|sessions?|search attributes?|worker deployments?)\b`)
	// A concurrency limit's `on_limit: queue` is the DSL's own word for its
	// line (AGENTS.md §7, "Queue"), never a Temporal task queue.
	concurrencyQueue := regexp.MustCompile(`\bon_limit:\s*queue\b`)
	for _, doc := range append(userFacingDocs(t), orkflowFixtures(t)...) {
		raw, err := os.ReadFile(doc)
		must.OK(t, err)
		for i, line := range strings.Split(string(raw), "\n") {
			if m := internalWord.FindString(concurrencyQueue.ReplaceAllString(line, "")); m != "" {
				t.Errorf("%s:%d names %q, an internal term (AGENTS.md §7.1): %s", doc, i+1, m, line)
			}
		}
	}
}

func TestOrkflowPatterns_HasItsSections(t *testing.T) {
	raw, err := os.ReadFile(guidePath)
	must.OK(t, err)
	var got []string
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "## ") {
			got = append(got, strings.TrimPrefix(line, "## "))
		}
	}
	if !reflect.DeepEqual(got, guideSections) {
		t.Fatalf("docs/ORKFLOW_PATTERNS.md sections =\n%q\nwant\n%q", got, guideSections)
	}
}

func TestOrkflowPatterns_StatesTheAgreedRules(t *testing.T) {
	raw, err := os.ReadFile(guidePath)
	must.OK(t, err)
	// Markdown wraps lines; a sentence is compared with its whitespace
	// collapsed, and with the emphasis markers removed.
	text := strings.Join(strings.Fields(strings.ReplaceAll(string(raw), "**", "")), " ")
	for _, sentence := range []string{
		"The platform moves and quotes data; a task computes.",
		"`env:` is a valid, expected way to configure any activity.",
		"Nothing in OrkStack expects a task to produce the same output from the same input.",
		"A task that mounts a secret is never cached.",
		"Activities are at-least-once.",
		"A failure handler never rescues the run.",
		// What a cancel and a terminate do to compensation.
		"Compensation is not guaranteed on a cancel or a terminate",
		"a run terminated from outside OrkStack runs no workflow code at all",
	} {
		if !strings.Contains(text, sentence) {
			t.Errorf("docs/ORKFLOW_PATTERNS.md does not state %q", sentence)
		}
	}
	if !strings.Contains(text, "ACTIVITY_IMAGES.md#network-and-caching-of-the-first-party-images") ||
		!strings.Contains(text, `"Network and caching of the first-party images"`) {
		t.Error(`docs/ORKFLOW_PATTERNS.md does not link docs/ACTIVITY_IMAGES.md, "Network and caching of the first-party images"`)
	}
}

// TestOrkflowPatterns_CitesNoCodeAnchors keeps the user-facing documents
// about user-facing names: no `internal/` or `cmd/` path, and no Go source
// path — a `*.go` token with a `/` in it — outside examples/. A bare file
// name (an image README naming its own main.go) is allowed.
func TestOrkflowPatterns_CitesNoCodeAnchors(t *testing.T) {
	codePath := regexp.MustCompile(`(^|[^A-Za-z0-9_])(internal/|cmd/)`)
	goPath := regexp.MustCompile(`[A-Za-z0-9_./-]*/[A-Za-z0-9_.-]+\.go\b`)
	docs := []string{guidePath, readmePath}
	for _, d := range imageDirs(t) {
		docs = append(docs, filepath.Join(d, "README.md"))
	}
	for _, doc := range docs {
		raw, err := os.ReadFile(doc)
		must.OK(t, err)
		for i, line := range strings.Split(string(raw), "\n") {
			if codePath.MatchString(line) {
				t.Errorf("%s:%d cites a code path: %s", doc, i+1, line)
			}
			for _, m := range goPath.FindAllString(line, -1) {
				if !strings.HasPrefix(strings.TrimLeft(m, "./"), "examples/") {
					t.Errorf("%s:%d cites Go source %q", doc, i+1, m)
				}
			}
		}
	}
}

// customImageLabel is the interface both example images declare: the same
// activity, so the same label, packed from each one's interface.ork.yaml.
const customImageLabel = `{"schemaVersion":1,"fields":{"as":{"type":"string","default":"report.txt"},"label":{"type":"string"},"src":{"type":"string"}},"values":{"argv":{"type":"array"},"artifact":{"type":"string"},"attempt":{"type":"number"},"each":{"type":"object"},"idempotencyKey":{"type":"string"},"label":{"type":"string"},"source":{"type":"string"},"stats":{"type":"object"},"taskId":{"type":"string"}}}`

func TestCustomImages_FollowTheDockerfileContract(t *testing.T) {
	dirs := imageDirs(t)
	if len(dirs) != 2 {
		t.Fatalf("example image directories = %v, want custom-image and custom-image-shell", dirs)
	}
	labelLine := regexp.MustCompile(`^LABEL ` + regexp.QuoteMeta(dsl.InterfaceLabel) + `='([^']*)'$`)
	readmeInterface := regexp.MustCompile(`(?s)## Interface\n(.*?)(\n## |\z)`)
	exec := regexp.MustCompile(`^ENTRYPOINT \[("[^"]+")(, "[^"]+")*\]$`)
	for _, dir := range dirs {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(dir, "Dockerfile"))
			must.OK(t, err)
			var labels []string
			user, entrypoint := false, false
			for _, line := range strings.Split(string(raw), "\n") {
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				// A Dockerfile has no trailing comment: `USER 1:1  # x`
				// makes the group "1  # x".
				if strings.Contains(line, " #") && !strings.HasPrefix(line, "LABEL ") {
					t.Errorf("instruction with a trailing comment: %s", line)
				}
				switch {
				case strings.HasPrefix(line, "FROM "):
					if !strings.HasPrefix(line, "FROM scratch") && !strings.Contains(line, "@sha256:") {
						t.Errorf("unpinned base: %s", line)
					}
				case line == "USER 65532:65532":
					user = true
				case strings.HasPrefix(line, "USER "):
					t.Errorf("USER is %q, want 65532:65532", line)
				case strings.HasPrefix(line, "ENTRYPOINT "):
					entrypoint = exec.MatchString(line)
					if !entrypoint {
						t.Errorf("ENTRYPOINT is not exec form: %s", line)
					}
				case strings.HasPrefix(line, "LABEL "+dsl.InterfaceLabel):
					m := labelLine.FindStringSubmatch(line)
					if m == nil {
						t.Errorf("LABEL is not one single-quoted line: %s", line)
						continue
					}
					labels = append(labels, m[1])
				}
			}
			if !user {
				t.Error("no USER 65532:65532")
			}
			if !entrypoint {
				t.Error("no exec-form ENTRYPOINT")
			}
			if len(labels) != 1 {
				t.Fatalf("%d interface labels, want exactly one", len(labels))
			}
			if _, err := dsl.ParseInterfaceLabel(labels[0]); err != nil {
				t.Errorf("ParseInterfaceLabel: %v", err)
			}
			if labels[0] != customImageLabel {
				t.Errorf("label =\n%s\nwant\n%s", labels[0], customImageLabel)
			}
			readme, err := os.ReadFile(filepath.Join(dir, "README.md"))
			must.OK(t, err)
			// The README points at the interface's one source and copies
			// nothing that could drift from it.
			m := readmeInterface.FindSubmatch(readme)
			if m == nil || !strings.Contains(string(m[1]), "[`interface.ork.yaml`](interface.ork.yaml)") {
				t.Errorf("README.md's Interface section does not link interface.ork.yaml")
			}
			if strings.Contains(string(readme), "LABEL "+dsl.InterfaceLabel) {
				t.Errorf("README.md copies the interface LABEL, which would drift from interface.ork.yaml")
			}
		})
	}
}

// TestExamples_WithMatchesTheImageInterfaces checks every example task's
// with: against the interface its image declares, read from the Dockerfile
// the image is built from — the check validate and apply run against the
// pushed image, without a registry. A catalog name reads
// images/activity-<name>; an example image reads examples/<dir>.
func TestExamples_WithMatchesTheImageInterfaces(t *testing.T) {
	labelLine := regexp.MustCompile(`(?m)^LABEL ` + regexp.QuoteMeta(dsl.InterfaceLabel) + `='([^']*)'$`)
	ifaceOf := func(t *testing.T, dockerfile string) *orkstackv1.ActivityInterface {
		raw, err := os.ReadFile(dockerfile)
		must.OK(t, err)
		m := labelLine.FindSubmatch(raw)
		if m == nil {
			t.Fatalf("%s declares no interface label", dockerfile)
		}
		iface, err := dsl.ParseInterfaceLabel(string(m[1]))
		must.OKf(t, err, "%s", dockerfile)
		return iface
	}
	catalog := dsl.BuiltinActivityCatalog()
	const examplePrefix = "localhost:5001/orkstack-examples/"
	checked := 0
	for _, path := range examplesAndFixtures(t) {
		wf, err := dsl.CompileFile(path)
		must.OK(t, err)
		for i, task := range wf.GetTasks() {
			var dockerfile string
			switch uses := task.GetUses(); {
			case catalog[uses] != "":
				dockerfile = filepath.Join("..", "..", "images", "activity-"+uses, "Dockerfile")
			case strings.HasPrefix(uses, examplePrefix):
				dir, _, _ := strings.Cut(strings.TrimPrefix(uses, examplePrefix), ":")
				dockerfile = filepath.Join(examplesDir, dir, "Dockerfile")
			default:
				continue // awaited, composed, or an image this repository does not build
			}
			checked++
			for _, issue := range dsl.CheckWith(i, task, ifaceOf(t, dockerfile)) {
				t.Errorf("%s task %q: %s: %s", filepath.Base(path), task.GetId(), issue.GetField(), issue.GetMessage())
			}
		}
	}
	if checked == 0 {
		t.Fatal("no task was checked")
	}
}

// TestExamples_KeepTheirDefinitionDigests holds every shipped example to the
// definition digest and version it compiled to when the golden was recorded.
// The document header (docs/DSL.md, "The document header") is not part of the
// definition, so adding it moves no line of the golden; only an example whose
// definition changed on purpose, with its version bumped, may.
// Regenerate with: go test ./internal/dsl -run '^TestExamples_KeepTheirDefinitionDigests$' -update
func TestExamples_KeepTheirDefinitionDigests(t *testing.T) {
	const golden = "testdata/example-digests.golden"
	var got strings.Builder
	for _, path := range shippedOrkflows(t) {
		wf, err := dsl.CompileFile(path)
		must.OKf(t, err, "%s", path)
		digest, err := dsl.DefinitionDigest(wf)
		must.OKf(t, err, "%s: digest", path)
		fmt.Fprintf(&got, "%s %s %s\n", filepath.Base(path), digest, wf.GetVersion())
	}
	if *updateCompat {
		must.OK(t, os.WriteFile(golden, []byte(got.String()), 0o644))
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatalf("read %s: %v (record it with -update)", golden, err)
	}
	if got.String() != string(want) {
		t.Fatalf("example digests moved:\n got:\n%s\nwant:\n%s", got.String(), want)
	}
}

// TestDocs_LinkWhatAnOrkflowDoesNotDeclare: the reasons schedules, triggers
// and webhooks are not keys of an Orkflow live in one section of the DSL
// reference, where an author looking for a `schedule:` key lands, and every
// document about those objects links it.
func TestDocs_LinkWhatAnOrkflowDoesNotDeclare(t *testing.T) {
	reference, err := os.ReadFile("../../docs/DSL.md")
	must.OK(t, err)
	if !strings.Contains(string(reference), "\n### What an Orkflow does not declare\n") {
		t.Fatal(`docs/DSL.md has no "### What an Orkflow does not declare" section`)
	}
	for _, doc := range []string{"ORKFLOW_SCHEDULES.md", "ORKFLOW_TRIGGERS.md", "AUTOMATION.md", "ORKFLOW_PATTERNS.md"} {
		raw, err := os.ReadFile(filepath.Join("../../docs", doc))
		must.OK(t, err)
		if !strings.Contains(string(raw), "(DSL.md#what-an-orkflow-does-not-declare)") {
			t.Errorf("docs/%s does not link DSL.md#what-an-orkflow-does-not-declare", doc)
		}
	}
}
