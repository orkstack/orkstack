package dsl

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// The first-party images are ordinary OCI images, but the rules they follow
// are this repository's contract (docs/OCI_ACTIVITY_CONTRACT.md §10.1–§10.2,
// docs/ACTIVITY_IMAGES.md). These tests read the files
// under images/ — as the label tests in activity_interface_test.go do — so a
// rule cannot be broken by an edit nobody runs a container for.

var (
	firstPartyImages = []string{"activity-shell", "activity-http", "activity-file", "activity-json", "activity-git", "activity-template"}
	transformImages  = []string{"activity-json", "activity-git", "activity-template"}
)

func readImageFile(t *testing.T, image, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "images", image, name))
	if err != nil {
		t.Fatalf("read images/%s/%s: %v", image, name, err)
	}
	return string(raw)
}

// dockerInstructions returns the Dockerfile's instruction lines (the first
// line of each instruction; continuation lines are not instructions).
func dockerInstructions(dockerfile string) []string {
	var out []string
	continued := false
	for _, line := range strings.Split(dockerfile, "\n") {
		trimmed := strings.TrimSpace(line)
		isContinuation := continued
		continued = strings.HasSuffix(trimmed, `\`)
		if isContinuation || trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		out = append(out, trimmed)
	}
	return out
}

func TestFirstPartyImages_DockerfileContract(t *testing.T) {
	for _, image := range firstPartyImages {
		t.Run(image, func(t *testing.T) {
			instructions := dockerInstructions(readImageFile(t, image, "Dockerfile"))
			var froms, labels int
			var user, entrypoint bool
			for _, line := range instructions {
				keyword := strings.ToUpper(strings.Fields(line)[0])
				// A Dockerfile has no inline comment: `USER 65532:65532 # x`
				// makes the group "65532 # x".
				if regexp.MustCompile(`\s#`).MatchString(line) {
					t.Errorf("instruction carries a trailing # comment: %s", line)
				}
				switch keyword {
				case "FROM":
					froms++
					if !strings.Contains(line, "@sha256:") {
						t.Errorf("FROM is not digest-pinned: %s", line)
					}
				case "USER":
					user = user || line == "USER 65532:65532"
				case "ENTRYPOINT":
					entrypoint = entrypoint || line == `ENTRYPOINT ["/usr/local/bin/entry.sh"]`
				case "VOLUME":
					t.Errorf("VOLUME shadows the workspace mounts: %s", line)
				case "LABEL":
					if strings.Contains(line, InterfaceLabel+"=") {
						labels++
					}
				}
			}
			if froms == 0 {
				t.Error("no FROM")
			}
			if !user {
				t.Error("no USER 65532:65532")
			}
			if !entrypoint {
				t.Error(`no exec-form ENTRYPOINT ["/usr/local/bin/entry.sh"]`)
			}
			if labels != 1 {
				t.Errorf("%d interface LABELs, want exactly one", labels)
			}
		})
	}
}

// markdownSection returns the body of `## <title>` up to the next `## `.
func markdownSection(t *testing.T, readme, title string) string {
	t.Helper()
	start := strings.Index(readme, "\n## "+title+"\n")
	if start < 0 {
		t.Fatalf("README has no `## %s` section", title)
	}
	body := readme[start+len("\n## "+title+"\n"):]
	if end := strings.Index(body, "\n## "); end >= 0 {
		body = body[:end]
	}
	return body
}

func TestTransformImages_EnvironmentDefaults(t *testing.T) {
	want := map[string][]string{
		"activity-json":     {"HOME=/orkstack/tmp", "TZ=UTC"},
		"activity-template": {"HOME=/orkstack/tmp", "TZ=UTC"},
		"activity-git": {"HOME=/orkstack/tmp", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null",
			"GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL=https"},
	}
	oneVariable := regexp.MustCompile(`^ENV ([A-Z_][A-Z0-9_]*)=(\S+)$`)
	for _, image := range transformImages {
		t.Run(image, func(t *testing.T) {
			dockerfile := readImageFile(t, image, "Dockerfile")
			var got []string
			for _, line := range dockerInstructions(dockerfile) {
				if !strings.HasPrefix(line, "ENV ") {
					continue
				}
				if !oneVariable.MatchString(line) {
					t.Errorf("ENV must set exactly one variable as ENV <NAME>=<value>: %s", line)
					continue
				}
				got = append(got, strings.TrimPrefix(line, "ENV "))
			}
			if !slices.Equal(got, want[image]) {
				t.Fatalf("ENV defaults = %v, want exactly %v", got, want[image])
			}
			if install := apkInstall.FindStringSubmatch(dockerfile); image != "activity-git" && (install == nil || !slices.Contains(strings.Fields(install[1]), "tzdata")) {
				t.Error("the image does not install tzdata, so a task's TZ would silently read as UTC")
			}
			environment := markdownSection(t, readImageFile(t, image, "README.md"), "Environment")
			for _, assignment := range want[image] {
				name, value, _ := strings.Cut(assignment, "=")
				documented := false
				for _, row := range strings.Split(environment, "\n") {
					if strings.Contains(row, name) && strings.Contains(row, value) {
						documented = true
						break
					}
				}
				if !documented {
					t.Errorf("README's Environment section has no row naming %s and its value %s", name, value)
				}
			}
		})
	}
}

// entryCode is an entry script with backslash-continued lines joined and
// comment lines dropped: the code a static check reads.
func entryCode(script string) []string {
	var out []string
	pending := ""
	for _, line := range strings.Split(script, "\n") {
		if strings.HasSuffix(line, `\`) {
			pending += strings.TrimSuffix(line, `\`) + " "
			continue
		}
		line = pending + line
		pending = ""
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		out = append(out, line)
	}
	return out
}

// isRunSupervisedCall is a line that CALLS run_supervised (not its
// definition).
func isRunSupervisedCall(line string) bool {
	return regexp.MustCompile(`\brun_supervised\s`).MatchString(line) && !strings.Contains(line, "run_supervised()")
}

func TestFirstPartyImages_EntryScriptContract(t *testing.T) {
	singlePipe := regexp.MustCompile(`(^|[^|])\|([^|]|$)`)
	for _, image := range transformImages {
		t.Run(image, func(t *testing.T) {
			script := readImageFile(t, image, "entry.sh")
			code := entryCode(script)
			joined := strings.Join(code, "\n")

			// The environment is the author's: never cleared, replaced or
			// re-executed (the user decision's regression guard).
			if regexp.MustCompile(`\benv\s+-i\b`).MatchString(joined) {
				t.Error("the script clears its environment with env -i")
			}
			if regexp.MustCompile(`(^|[\s;&|(])exec(\s|$)`).MatchString(joined) {
				t.Error("the script re-executes itself with exec")
			}
			for _, m := range regexp.MustCompile(`\bunset\s+([A-Za-z_][A-Za-z0-9_]*)`).FindAllStringSubmatch(joined, -1) {
				if !regexp.MustCompile(`(?m)^\s*` + m[1] + `=`).MatchString(joined) {
					t.Errorf("the script unsets %s, a variable it does not assign itself", m[1])
				}
			}

			if !regexp.MustCompile(`(?m)^set -u$`).MatchString(joined) {
				t.Error("no `set -u`")
			}
			if regexp.MustCompile(`(?m)^\s*set -[a-z]*e`).MatchString(joined) {
				t.Error("`set -e` is forbidden (§10.2): a failing command must reach fail(), not end the script")
			}
			umask, firstRedirect := -1, -1
			for i, line := range code {
				if umask < 0 && strings.TrimSpace(line) == "umask 022" {
					umask = i
				}
				if firstRedirect < 0 && strings.Contains(line, ">") {
					firstRedirect = i
				}
			}
			if umask < 0 || firstRedirect < 0 || umask > firstRedirect {
				t.Errorf("umask 022 (line %d) must precede the first > (line %d)", umask, firstRedirect)
			}
			if !strings.Contains(joined, `with.op is required" >&2`) || !strings.Contains(joined, `unknown op '$op'" >&2`) ||
				strings.Count(joined, "exit 2") < 2 {
				t.Error("both exit-2 branches (with.op is required, unknown op) must exist")
			}
			firstCall := -1
			for i, line := range code {
				if !isRunSupervisedCall(line) {
					continue
				}
				if firstCall < 0 {
					firstCall = i
				}
				if regexp.MustCompile(`\$\([^)]*\brun_supervised\b`).MatchString(line) {
					t.Errorf("run_supervised inside $( … ) (§10.1 rule 2b): %s", strings.TrimSpace(line))
				}
				if singlePipe.MatchString(line) {
					t.Errorf("run_supervised in a pipeline (§10.1 rule 2b): %s", strings.TrimSpace(line))
				}
			}
			if firstCall < 0 {
				t.Fatal("no run_supervised call: the work is never supervised")
			}

			switch image {
			case "activity-git":
				redact := -1
				for i, line := range code {
					if strings.Contains(line, `git config --file /dev/null --type=bool --default "$GIT_TRACE_REDACT"`) {
						redact = i
						break
					}
				}
				if redact < 0 || redact > firstCall {
					t.Errorf("the GIT_TRACE_REDACT check (line %d) must precede the first run_supervised call (line %d)", redact, firstCall)
				}
			case "activity-template":
				if strings.Contains(script, "--config") {
					t.Error("the script passes --config, which would overrule a task's GOMPLATE_CONFIG without a word")
				}
				if regexp.MustCompile(`\$\{?GOMPLATE_CONFIG`).MatchString(joined) {
					t.Error("the script tests GOMPLATE_CONFIG; it is gomplate's to honour")
				}
				check := strings.Index(joined, `-f "$TMP/rendered"`)
				move := strings.Index(joined, `mv "$TMP/rendered"`)
				if check < 0 || move < 0 || check > move {
					t.Error(`the script must check [ -f "$TMP/rendered" ] before it moves the render`)
				}
			}
		})
	}
}

// jqCommand is one simple command whose first word is jq, as the entry
// script spells it.
type jqCommand struct {
	words []string
	line  string
}

// shellScan walks one joined line of shell and returns every simple command
// whose first word is `jq` (alone, after run_supervised, after `$(`, or after
// a control word) and every pipeline into jq. It knows single and double
// quotes and nested command substitutions; that is all the entry scripts use.
func shellScan(line string) (commands []jqCommand, pipedIntoJq bool) {
	controlWords := map[string]bool{"if": true, "then": true, "else": true, "elif": true, "do": true,
		"while": true, "until": true, "!": true, "{": true, "run_supervised": true}
	var scan func(i int, sub bool) int
	scan = func(i int, sub bool) int {
		atStart, afterPipe := true, false
		var capture []string
		capturing := false
		finish := func() {
			if capturing {
				commands = append(commands, jqCommand{words: capture, line: line})
			}
			capturing, capture = false, nil
		}
		for i < len(line) {
			c := line[i]
			switch {
			case c == ' ' || c == '\t':
				i++
			case c == ')' && sub:
				finish()
				return i + 1
			case c == '|' || c == ';' || c == '&':
				finish()
				single := c == '|' && (i+1 >= len(line) || line[i+1] != '|') && (i == 0 || line[i-1] != '|')
				for i < len(line) && (line[i] == c) {
					i++
				}
				atStart, afterPipe = true, single
			case c == '(' || c == ')':
				finish()
				atStart = true
				i++
			case c == '>' || c == '<':
				// A redirection ends the words a capture reads.
				if capturing {
					commands = append(commands, jqCommand{words: capture, line: line})
					capturing, capture = false, nil
				}
				i++
				for i < len(line) && (line[i] == '>' || line[i] == '&') {
					i++
				}
				_, i = readShellWord(line, i, scan)
				atStart = false
			default:
				word, next := readShellWord(line, i, scan)
				if next < len(line) && (line[next] == '>' || line[next] == '<') && regexp.MustCompile(`^[0-9]+$`).MatchString(word) {
					i = next // an fd number: the redirection follows
					continue
				}
				i = next
				switch {
				case capturing:
					capture = append(capture, word)
				case atStart && word == "jq":
					if afterPipe {
						pipedIntoJq = true
					}
					capturing, capture = true, nil
					atStart = false
				case atStart && controlWords[word]:
					// still at a command's start
				default:
					atStart = false
				}
				afterPipe = false
			}
		}
		finish()
		return i
	}
	scan(0, false)
	return commands, pipedIntoJq
}

// readShellWord reads one word starting at i — quotes kept, nested $( )
// scanned for commands of their own — and returns it and the index after it.
func readShellWord(line string, i int, scan func(int, bool) int) (string, int) {
	start := i
	for i < len(line) {
		c := line[i]
		switch {
		case c == '\'':
			end := strings.IndexByte(line[i+1:], '\'')
			if end < 0 {
				return line[start:], len(line)
			}
			i += end + 2
		case c == '"':
			i++
			for i < len(line) && line[i] != '"' {
				switch {
				case line[i] == '\\':
					i += 2
				case strings.HasPrefix(line[i:], "$("):
					i = scan(i+2, true)
				default:
					i++
				}
			}
			i++
		case c == '\\':
			i += 2
		case strings.HasPrefix(line[i:], "$("):
			i = scan(i+2, true)
		case c == ' ' || c == '\t' || c == '|' || c == ';' || c == '&' || c == '>' || c == '<' || c == '(' || c == ')':
			return line[start:i], i
		default:
			i++
		}
	}
	if i > len(line) {
		i = len(line)
	}
	return line[start:i], i
}

func TestTransformImages_NoJqReadsStdin(t *testing.T) {
	nullInput := regexp.MustCompile(`^-[A-Za-z]*n[A-Za-z]*$`)
	fileOperand := regexp.MustCompile(`^"\$[^"]*"$`)
	for _, image := range transformImages {
		t.Run(image, func(t *testing.T) {
			var found int
			for _, line := range entryCode(readImageFile(t, image, "entry.sh")) {
				commands, piped := shellScan(line)
				if piped {
					t.Errorf("a pipeline into jq reads stdin: %s", strings.TrimSpace(line))
				}
				for _, cmd := range commands {
					found++
					ok := false
					for _, w := range cmd.words {
						if nullInput.MatchString(w) || w == "--null-input" {
							ok = true
						}
					}
					if n := len(cmd.words); n > 0 && fileOperand.MatchString(cmd.words[n-1]) {
						ok = true
					}
					if !ok {
						t.Errorf("jq %s has neither -n nor a file operand, so it would read stdin: %s",
							strings.Join(cmd.words, " "), strings.TrimSpace(cmd.line))
					}
				}
			}
			if found < 5 {
				t.Fatalf("found %d jq commands; the scanner is not reading the script", found)
			}
		})
	}
}

func TestShellScan_FindsWhatTheStdinRuleIsAbout(t *testing.T) {
	for _, tc := range []struct {
		line  string
		words []string
		piped bool
	}{
		{`x=$(jq -r '.a | .b' "$CONFIG")`, []string{"-r", `'.a | .b'`, `"$CONFIG"`}, false},
		{`run_supervised jq -c -f "$F" "$TMP/in" > "$TMP/out" || fail "jq failed (jq exit 1)"`, []string{"-c", "-f", `"$F"`, `"$TMP/in"`}, false},
		{`jq -n '[]' > "$TMP/x"`, []string{"-n", "'[]'"}, false},
		{`if jq -e 'has("a")' "$CONFIG" >/dev/null 2>&1; then`, []string{"-e", `'has("a")'`, `"$CONFIG"`}, false},
		{`printf '%s' "$x" | jq .`, []string{"."}, true},
		{`fail "the filter failed (jq exit $rc)"`, nil, false},
		{`echo "activity-json: $(jq -n --version)"`, []string{"-n", "--version"}, false},
	} {
		commands, piped := shellScan(tc.line)
		var got []string
		if len(commands) > 0 {
			got = commands[0].words
		}
		if len(commands) > 1 || !slices.Equal(got, tc.words) || piped != tc.piped {
			t.Errorf("shellScan(%s) = %v (%d commands), piped=%v; want %v piped=%v", tc.line, got, len(commands), piped, tc.words, tc.piped)
		}
	}
}

// shellFunction returns a function's text, from `name() {` to the first
// line that is exactly `}`.
func shellFunction(t *testing.T, script, name string) string {
	t.Helper()
	start := strings.Index(script, "\n"+name+"() {\n")
	if start < 0 {
		t.Fatalf("no %s() function", name)
	}
	body := script[start+1:]
	end := strings.Index(body, "\n}\n")
	if end < 0 {
		t.Fatalf("%s() is not closed", name)
	}
	return body[:end+2]
}

func TestFirstPartyImages_SharedHelpersAreByteIdentical(t *testing.T) {
	for helper, images := range map[string][]string{
		"run_supervised": {"activity-http", "activity-file", "activity-json", "activity-git", "activity-template"},
		"resolve_read":   {"activity-file", "activity-json", "activity-template", "activity-git"},
		"check_name":     {"activity-file", "activity-json", "activity-template", "activity-git"},
	} {
		reference := shellFunction(t, readImageFile(t, images[0], "entry.sh"), helper)
		for _, image := range images[1:] {
			if got := shellFunction(t, readImageFile(t, image, "entry.sh"), helper); got != reference {
				t.Errorf("%s in %s differs from %s's:\n%s\nwant:\n%s", helper, image, images[0], got, reference)
			}
		}
	}
}

// gomplateImage is the Dockerfile's gomplate stage: the project's own image
// for a release, by its tag and the digest of its multi-arch index.
var gomplateImage = regexp.MustCompile(`(?m)^FROM docker\.io/hairyhenderson/gomplate:v(\d+\.\d+\.\d+)@sha256:[0-9a-f]{64} AS gomplate$`)

func TestActivityTemplate_GomplateIsAPinnedVerifiedRelease(t *testing.T) {
	dockerfile := readImageFile(t, "activity-template", "Dockerfile")
	// The shape of a pinned official image, not which release: a bump
	// changes the tag and the digest together, and this holds whichever it
	// moves to.
	if !gomplateImage.MatchString(dockerfile) {
		t.Errorf("Dockerfile has no gomplate stage from hairyhenderson/gomplate:vX.Y.Z pinned by digest (/%s/)", gomplateImage)
	}
	if !regexp.MustCompile(`(?m)^COPY --from=gomplate --chmod=0555 /gomplate /usr/local/bin/gomplate$`).MatchString(dockerfile) {
		t.Error("Dockerfile does not copy the image's /gomplate into /usr/local/bin, read-only and executable")
	}
	// Fetching the binary at build time is what a shared runner's rate limit
	// refused; a registry pull of the pinned image is what replaces it.
	for _, forbidden := range []string{"go install", "golang:", "releases/download", "wget ", "curl "} {
		if strings.Contains(dockerfile, forbidden) {
			t.Errorf("Dockerfile contains %q: gomplate must be the published image's binary, neither built nor downloaded", forbidden)
		}
	}
}

func TestActivityTemplate_CachingInventoryNamesThePinnedVersion(t *testing.T) {
	m := gomplateImage.FindStringSubmatch(readImageFile(t, "activity-template", "Dockerfile"))
	if m == nil {
		t.Fatal("Dockerfile has no pinned gomplate image")
	}
	caching := markdownSection(t, readImageFile(t, "activity-template", "README.md"), "Caching")
	if !strings.Contains(caching, "gomplate "+m[1]) {
		t.Errorf("the Caching section does not name gomplate %s, the pinned version", m[1])
	}
	for _, other := range regexp.MustCompile(`gomplate (\d+\.\d+\.\d+)`).FindAllStringSubmatch(caching, -1) {
		if other[1] != m[1] {
			t.Errorf("the Caching section names gomplate %s, but the Dockerfile pins %s: re-derive the inventory", other[1], m[1])
		}
	}
	for _, want := range []string{"time.Since", "time.Until", "HOSTNAME"} {
		if !strings.Contains(caching, want) {
			t.Errorf("the Caching section does not list %s", want)
		}
	}
}

func TestTransformImages_PinTheirToolVersions(t *testing.T) {
	for image, constraints := range map[string][]string{
		"activity-json":     {"'jq~1.8'"},
		"activity-template": {"'jq~1.8'"},
		"activity-git":      {"'git~2.54'", "'jq~1.8'"},
		"activity-http":     {"'jq~1.8'", "'curl~8.23'", "'trurl~0.16'"},
	} {
		dockerfile := readImageFile(t, image, "Dockerfile")
		for _, c := range constraints {
			if !strings.Contains(dockerfile, c) {
				t.Errorf("%s does not install %s", image, c)
			}
		}
	}
}

const secretNeverCached = "A task that mounts a secret is never cached"

func TestTransformImages_ReadmesStateCachingEnvironmentAndInterface(t *testing.T) {
	codeAnchor := regexp.MustCompile(`\.go\b|internal/`)
	for _, image := range transformImages {
		t.Run(image, func(t *testing.T) {
			readme := readImageFile(t, image, "README.md")
			caching := markdownSection(t, readme, "Caching")
			environment := markdownSection(t, readme, "Environment")
			markdownSection(t, readme, "Interface")
			for _, want := range []string{secretNeverCached, "Unsafe to cache when", "Recommended practice"} {
				if !strings.Contains(caching, want) {
					t.Errorf("Caching section lacks %q", want)
				}
			}
			var specific []string
			switch image {
			case "activity-git":
				specific = []string{"commit id"}
			default:
				specific = []string{"HOSTNAME", "network: none"}
			}
			for _, want := range specific {
				if !strings.Contains(caching, want) {
					t.Errorf("Caching section lacks %q", want)
				}
			}
			for name, section := range map[string]string{"Caching": caching, "Environment": environment} {
				if loc := codeAnchor.FindString(section); loc != "" {
					t.Errorf("%s section carries a code anchor (%q): user-facing text restates rules, never files", name, loc)
				}
			}
			var envWants []string
			switch image {
			case "activity-git":
				envWants = []string{"GIT_SSL_NO_VERIFY", "GIT_TRACE_REDACT"}
			case "activity-template":
				envWants = []string{"GOMPLATE_CONFIG", "GOMPLATE_TYPE_PARAM", "missingKey"}
			}
			for _, want := range envWants {
				if !strings.Contains(environment, want) {
					t.Errorf("Environment section lacks %q", want)
				}
			}
		})
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "ACTIVITY_IMAGES.md"))
	if err != nil {
		t.Fatalf("read docs/ACTIVITY_IMAGES.md: %v", err)
	}
	if !strings.Contains(string(raw), secretNeverCached) {
		t.Errorf("docs/ACTIVITY_IMAGES.md lacks %q", secretNeverCached)
	}
}

// TestFirstPartyImages_EveryDirectoryIsAnImage keeps this file's list honest:
// a new images/activity-* directory must be named here (and in the catalog).
func TestFirstPartyImages_EveryDirectoryIsAnImage(t *testing.T) {
	dirs, err := filepath.Glob(filepath.Join("..", "..", "images", "activity-*"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, d := range dirs {
		got = append(got, filepath.Base(d))
	}
	want := slices.Clone(firstPartyImages)
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Fatalf("images/ holds %v, this test names %v", got, want)
	}
}

// apkImages are the Dockerfiles that install Alpine packages: the first-party
// activity images, and the contract fixtures a proof builds.
var apkImages = []string{
	"images/activity-shell", "images/activity-http", "images/activity-file", "images/activity-json", "images/activity-git", "images/activity-template",
	"test/fixtures/provider-bash", "test/fixtures/source-bash", "test/fixtures/source-hostile",
}

// alpineMirrors are the mirrors every image reads by default: Alpine's CDN and
// two mirrors of its official list run apart from it and from each other,
// each found carrying every pin on 2026-12-09. That day a CDN edge served a
// GitHub runner an index without the pinned fixes while mirrors.edge.kernel.org
// had not synced for 13 days, and the two together failed main's nightly.
const alpineMirrors = "https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine"

// apkMirrors is the ARG naming the Alpine mirrors apk reads as one.
var apkMirrors = regexp.MustCompile(`(?m)^ARG ALPINE_MIRRORS="([^"]+)"$`)

// apkInstallForm is the apk add instruction every Alpine image writes,
// PACKAGES and MESSAGE aside: every mirror of ALPINE_MIRRORS, and nothing
// else, as the repositories of the image's own release; then the packages,
// tried again, a bounded number of times, only when apk could not fetch an
// index; then what to do when none carries a pinned fix.
const apkInstallForm = `RUN set -f -- --no-cache --repositories-file /dev/null; \
    release="$(cut -d. -f1,2 /etc/alpine-release)"; \
    for m in $ALPINE_MIRRORS; do set -- "$@" -X "$m/v$release/main" -X "$m/v$release/community"; done; \
    log="$(mktemp)" || exit 1; try=1; pause=5; \
    until apk add "$@" PACKAGES >"$log" 2>&1; do \
        cat "$log"; \
        grep -q '^WARNING: fetching .*/APKINDEX\.tar\.gz: ' "$log" && [ "$try" -lt 4 ] \
        || { rm -f "$log"; echo "MESSAGE" >&2; exit 1; }; \
        echo "apk could not fetch an Alpine index (attempt $try of 4); trying again in $pause s" >&2; \
        sleep "$pause"; try=$((try + 1)); pause=$((pause * 2)); \
    done; \
    cat "$log"; rm -f "$log"`

// apkInstall matches apkInstallForm, capturing the packages and the message.
var apkInstall = regexp.MustCompile(strings.NewReplacer(
	regexp.QuoteMeta("PACKAGES"), `([^\n]+)`,
	regexp.QuoteMeta("MESSAGE"), `([^"]+)`,
).Replace(regexp.QuoteMeta(apkInstallForm)))

// TestAlpineImages_ReadEveryMirrorAsOne: a package pinned to a fixed version
// installs while any one mirror of ALPINE_MIRRORS carries it, so a mirror
// that lags (each has, by hours) or cannot be reached breaks no build; and when
// none carries it yet, the build says so and what to do. apk merges every
// repository it is given and takes the newest version that satisfies a pin:
// that is the whole mechanism. A lag is never retried: only an index apk could
// not fetch is (TestAlpineImages_TryAgainOnlyWhenAnIndexCouldNotBeFetched).
func TestAlpineImages_ReadEveryMirrorAsOne(t *testing.T) {
	for _, dir := range apkImages {
		t.Run(dir, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", dir, "Dockerfile"))
			if err != nil {
				t.Fatal(err)
			}
			dockerfile := string(raw)
			m := apkMirrors.FindStringSubmatch(dockerfile)
			if m == nil {
				t.Fatal(`no ARG ALPINE_MIRRORS="<mirror> <mirror> ...": apk reads only the base's one repository, so a lagging mirror fails the build`)
			}
			hosts := map[string]bool{}
			for _, mirror := range strings.Fields(m[1]) {
				if !strings.HasPrefix(mirror, "https://") || strings.HasSuffix(mirror, "/") {
					t.Errorf("mirror %q: want https://<host>/<path>, no trailing slash", mirror)
				}
				host, _, _ := strings.Cut(strings.TrimPrefix(mirror, "https://"), "/")
				hosts[host] = true
			}
			if len(hosts) < 3 {
				t.Errorf("ALPINE_MIRRORS names %d host(s); want at least three, so two that lag at once still leave the build a source", len(hosts))
			}
			if m[1] != alpineMirrors {
				t.Errorf("ALPINE_MIRRORS = %q; want %q", m[1], alpineMirrors)
			}
			runs := regexp.MustCompile(`(?m)^[^#\n]*\bapk add\b`).FindAllStringIndex(dockerfile, -1)
			install := apkInstall.FindAllStringSubmatch(dockerfile, -1)
			if len(runs) != 1 || len(install) != 1 {
				t.Fatalf("%d apk add instructions, %d of the merged-mirror form; want one, of that form", len(runs), len(install))
			}
			// An ARG is in scope only in the stage that declares it, and only
			// after it: elsewhere apk would be given no repository at all.
			froms := regexp.MustCompile(`(?m)^FROM `).FindAllStringIndex(dockerfile, -1)
			arg, run := apkMirrors.FindStringIndex(dockerfile)[0], apkInstall.FindStringIndex(dockerfile)[0]
			if len(froms) == 0 || arg < froms[len(froms)-1][0] || arg > run {
				t.Error("ARG ALPINE_MIRRORS is not declared in the final stage before the apk add that reads it")
			}
			if !strings.Contains(install[0][2], "ALPINE_MIRRORS") || !strings.Contains(install[0][2], "breaks: world") {
				t.Errorf("the failure says %q; want it to name ALPINE_MIRRORS and what apk's breaks: world[...] means", install[0][2])
			}
			if strings.Contains(strings.Join(dockerInstructions(dockerfile), "\n"), "/etc/apk/repositories") {
				t.Error("an instruction touches /etc/apk/repositories; the image keeps the one its base wrote")
			}
		})
	}
}

// runInstruction returns the shell command of the Dockerfile's RUN
// instruction whose text contains needle, as Docker hands it to /bin/sh -c:
// its continuation lines joined. It returns "" when no RUN has needle.
func runInstruction(dockerfile, needle string) string {
	var cmd strings.Builder
	in := false
	for _, line := range strings.Split(dockerfile, "\n") {
		if !in && !strings.HasPrefix(line, "RUN ") {
			continue
		}
		if !in {
			cmd.Reset()
			line = strings.TrimPrefix(line, "RUN ")
		}
		body, continued := strings.CutSuffix(line, `\`)
		cmd.WriteString(body)
		if in = continued; !in && strings.Contains(cmd.String(), needle) {
			return cmd.String()
		}
	}
	return ""
}

// fakeApk stands in for apk where a real mirror cannot fail on demand: a fetch
// of an index that fails for a moment (DNS, as in buildkit), then succeeds.
// Call n acts as the n-th outcome of FAKE_OUTCOMES (the last one repeats).
const fakeApk = `#!/bin/sh
n=$(( $(cat "$FAKE/calls" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$FAKE/calls"
outcome=$(echo "$FAKE_OUTCOMES" | cut -d, -f"$n"); [ -n "$outcome" ] || outcome=${FAKE_OUTCOMES##*,}
case $outcome in
fetch) echo "WARNING: fetching https://m/alpine/v3.24/main/x86_64/APKINDEX.tar.gz: DNS: transient error (try again later)"
	echo "ERROR: unable to select packages:"; echo "    breaks: world[zlib~1.4]"; exit 1 ;;
fetch-ok) echo "WARNING: fetching https://m/alpine/v3.24/main/x86_64/APKINDEX.tar.gz: DNS: transient error (try again later)"
	echo "OK: call $n"; exit 0 ;;
breaks) echo "ERROR: unable to select packages:"; echo "    breaks: world[zlib~1.4]"; exit 1 ;;
ok) echo "OK: call $n"; exit 0 ;;
esac
exit 99
`

// TestAlpineImages_TryAgainOnlyWhenAnIndexCouldNotBeFetched runs each image's
// apk add instruction, as Docker hands it to /bin/sh, against fakeApk: apk does
// not try a failed index fetch again, so one DNS blip in a build would fail
// it. The instruction tries again, a bounded number of times with a growing
// pause, only when apk said it could not fetch an index; a refusal with every
// index read (a lagging mirror's breaks: world) fails at once with the
// message, and nothing is left in the image. It runs under the host's sh, so it
// checks the logic as POSIX; busybox ash, which a build runs it under, is
// checked by building the images.
func TestAlpineImages_TryAgainOnlyWhenAnIndexCouldNotBeFetched(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh: ", err)
	}
	cases := []struct {
		name, outcomes string
		wantOK         bool
		wantCalls      int
		wantSleeps     string
	}{
		{"installs at once", "ok", true, 1, ""},
		{"an index fetch failed and the install still succeeded", "fetch-ok", true, 1, ""},
		{"an index fetch failed for a moment", "fetch,ok", true, 2, "5\n"},
		{"index fetches failed twice, then a lag refused", "fetch,fetch,breaks", false, 3, "5\n10\n"},
		{"index fetches never succeed", "fetch", false, 4, "5\n10\n20\n"},
		{"a lag refuses with every index read", "breaks", false, 1, ""},
	}
	for _, dir := range apkImages {
		raw, err := os.ReadFile(filepath.Join("..", "..", dir, "Dockerfile"))
		if err != nil {
			t.Fatal(err)
		}
		// The instruction as written, not as apkInstallForm says it should be,
		// so the behaviour is checked even where the form is not.
		script := runInstruction(string(raw), "apk add")
		if script == "" {
			t.Fatalf("%s: no RUN instruction runs apk add", dir)
		}
		message := regexp.MustCompile(`echo "(apk could not install[^"]+)" >&2; exit 1;`).FindStringSubmatch(script)
		if message == nil {
			t.Fatalf("%s: the apk add instruction says nothing when it fails", dir)
		}
		for _, tc := range cases {
			t.Run(dir+"/"+tc.name, func(t *testing.T) {
				fake, tmp := t.TempDir(), t.TempDir()
				bin := filepath.Join(fake, "bin")
				if err := os.Mkdir(bin, 0o755); err != nil {
					t.Fatal(err)
				}
				for name, body := range map[string]string{
					"apk":   fakeApk,
					"sleep": "#!/bin/sh\necho \"$1\" >> \"$FAKE/sleeps\"\n",
				} {
					if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				cmd := exec.Command("sh", "-c", script)
				cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
					"FAKE="+fake, "FAKE_OUTCOMES="+tc.outcomes, "TMPDIR="+tmp, "ALPINE_MIRRORS="+alpineMirrors)
				var stdout, stderr strings.Builder
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				err := cmd.Run()
				if ok := err == nil; ok != tc.wantOK {
					t.Fatalf("succeeded = %v (%v); want %v\nstdout:\n%s\nstderr:\n%s", ok, err, tc.wantOK, stdout.String(), stderr.String())
				}
				if !tc.wantOK {
					var exit *exec.ExitError
					if !errors.As(err, &exit) || exit.ExitCode() != 1 {
						t.Errorf("failed with %v; want exit status 1", err)
					}
				}
				calls, _ := os.ReadFile(filepath.Join(fake, "calls"))
				if got := strings.TrimSpace(string(calls)); got != strconv.Itoa(tc.wantCalls) {
					t.Errorf("apk ran %s time(s); want %d", got, tc.wantCalls)
				}
				sleeps, _ := os.ReadFile(filepath.Join(fake, "sleeps"))
				if string(sleeps) != tc.wantSleeps {
					t.Errorf("paused %q; want %q", sleeps, tc.wantSleeps)
				}
				// What apk said on each attempt is in the build's log.
				if got := strings.Count(stdout.String(), "OK: call") + strings.Count(stdout.String(), "ERROR: unable"); got != tc.wantCalls {
					t.Errorf("the output of %d apk attempt(s) is shown; want %d\nstdout:\n%s", got, tc.wantCalls, stdout.String())
				}
				want := strings.ReplaceAll(message[1], "$ALPINE_MIRRORS", alpineMirrors)
				if got := strings.Contains(stderr.String(), want); got == tc.wantOK {
					t.Errorf("the failure message shown = %v; want %v\nstderr:\n%s", got, !tc.wantOK, stderr.String())
				}
				if left, _ := os.ReadDir(tmp); len(left) != 0 {
					t.Errorf("left %d file(s) in TMPDIR, which would be in the image", len(left))
				}
			})
		}
	}
}

// TestFirstPartyImages_GitCAFileReplacesTheTrustStore runs the ca_file branch
// of activity-git's entry script with a task's own GIT_SSL_CAINFO and
// GIT_SSL_CAPATH already set, and checks what the branch exports: a ca_file
// bundle replaces git's trust store, so libcurl's compiled CApath
// (/etc/ssl/certs) must not stay in force beside it.
func TestFirstPartyImages_GitCAFileReplacesTheTrustStore(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh: ", err)
	}
	script := readImageFile(t, "activity-git", "entry.sh")
	const open = "\nif has_key ca_file; then\n"
	start := strings.Index(script, open)
	if start < 0 {
		t.Fatal("activity-git entry.sh has no `if has_key ca_file; then` branch")
	}
	rest := script[start+1:]
	end := strings.Index(rest, "\nfi\n")
	if end < 0 {
		t.Fatal("the ca_file branch of activity-git entry.sh is not closed")
	}
	branch := rest[:end+len("\nfi\n")]
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, []byte("-----BEGIN CERTIFICATE-----\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	harness := `set -u
CONFIG=/dev/null
RESOLVED=
has_key() { [ "$1" = ca_file ]; }
jq() { printf '%s\n' "$CA_FILE"; }
resolve_read() { RESOLVED=$CA_FILE; }
fail() { echo "activity-git: $1" >&2; exit 1; }
GIT_SSL_CAINFO=/task/ca.pem
GIT_SSL_CAPATH=/etc/ssl/certs
export GIT_SSL_CAINFO GIT_SSL_CAPATH
` + branch + `
printf '%s\n' "$GIT_SSL_CAINFO" "$GIT_SSL_CAPATH"
`
	cmd := exec.Command("sh", "-c", harness)
	cmd.Env = append(os.Environ(), "CA_FILE="+ca)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("running the ca_file branch: %v\n%s", err, out)
	}
	got := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	want := []string{ca, "/var/empty"}
	if !slices.Equal(got, want) {
		t.Fatalf("ca_file exports GIT_SSL_CAINFO and GIT_SSL_CAPATH = %q; want %q: ca_file replaces git's trust store", got, want)
	}
}
