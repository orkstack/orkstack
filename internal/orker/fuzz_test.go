package orker

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/quantity"
	"github.com/orkstack/orkstack/internal/stablejson"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// FuzzRenderer_ARenderedValueIsTheValue: a value reaches a rendered string
// exactly as it is, whatever bytes it holds. Rendering substitutes data and
// never re-reads it as a template, so data that spells an action, a marker or
// a quote is still just data.
func FuzzRenderer_ARenderedValueIsTheValue(f *testing.F) {
	for _, seed := range []string{
		"", "hello", "{{ .inputs.value }}", "{{", "}}", "<no value>", "x <no value> y", "a\nb", "'; rm -rf /", "$(id)", "%s %d", "\\", "\xff\xfe",
		"\u00e9\u2028", strings.Repeat("{{ . }}", 20), "<no\x01value>", "<nil>", "{{ index .inputs \"value\" }}",
	} {
		f.Add(seed, "prefix ", " suffix")
	}
	// The characters of the nil marker put together across the text and the
	// value, and a value or text that holds the marker whole.
	f.Add("value>", "<no ", "")
	f.Add("", "<no ", " value>")
	f.Add("value", "see <no ", "> here")
	f.Add("<no value", "", ">")
	f.Add("<no", "", " value>")
	f.Add("<no value>", "<no value>", "<no value>")
	f.Fuzz(func(t *testing.T, value, before, after string) {
		r := testRenderer(map[string]any{"value": value}, nil, nil, nil, nil)
		// before and after are template text, the author's, so only plain text
		// (no brace that could join the action's) is part of this property.
		if strings.ContainsAny(before+after, "{}") {
			return
		}
		got, err := r.render(context.Background(), map[string]any{
			"plain":  "{{ .inputs.value }}",
			"around": before + "{{ .inputs.value }}" + after,
			"nested": map[string]any{"list": []any{"{{ .inputs.value }}", 1.5, true, nil}},
		})
		must.OKf(t, err, "render with the value %q", value)
		if got["plain"] != value {
			t.Fatalf("the value %q rendered as %q", value, got["plain"])
		}
		if got["around"] != before+value+after {
			t.Fatalf("the value %q rendered between %q and %q as %q", value, before, after, got["around"])
		}
		list := got["nested"].(map[string]any)["list"].([]any)
		if list[0] != value || list[1] != 1.5 || list[2] != true || list[3] != nil {
			t.Fatalf("a nested value rendered as %v", list)
		}
	})
}

// FuzzRenderer_ShHelperQuotesAnyValueAsOneShellArgument: AGENTS.md §6 says
// shell commands must not interpolate untrusted input without the templating
// layer's escaping. For any bytes a shell can be handed, the sh helper's
// output is one word the shell reads back as exactly those bytes.
func FuzzRenderer_ShHelperQuotesAnyValueAsOneShellArgument(f *testing.F) {
	for _, seed := range []string{
		"it's data", "a'b'c", "$(printf INJECTED)", "`printf INJECTED`", "value; printf INJECTED", "first\nprintf INJECTED", "-n", "", "'", "''",
		"\\", "*", "~", "!", "${HOME}", "\t", " ", "a\\'b", "'\\''", "\xff", "\u00e9", "\r\n", "#", "&", "|", "<(x)", "\\\n",
	} {
		f.Add(seed)
	}
	shell, err := exec.LookPath("sh")
	must.OKf(f, err, "the sh helper is proven against a real shell")
	f.Fuzz(func(t *testing.T, value string) {
		if strings.IndexByte(value, 0) >= 0 {
			return // a NUL byte cannot be part of a command line
		}
		r := testRenderer(map[string]any{"value": value}, nil, nil, nil, nil)
		got, err := r.render(context.Background(), map[string]any{"quoted": "{{ sh .inputs.value }}"})
		must.OKf(t, err, "render %q", value)
		quoted := got["quoted"].(string)
		script := `set -- ` + quoted + `; [ "$#" -eq 1 ] || exit 91; printf '%s' "$1"`
		out, err := exec.Command(shell, "-c", script).CombinedOutput()
		if err != nil {
			t.Fatalf("the shell rejected %q for the value %q: %v: %s", quoted, value, err, out)
		}
		if string(out) != value {
			t.Fatalf("the shell read %q as %q, want %q", quoted, out, value)
		}
	})
}

// FuzzReadValues: the container's values.json is untrusted bytes. It is
// accepted, and returned verbatim, only when it is a regular file of at most
// the limit holding one valid UTF-8 JSON object; everything else is a
// contract violation with a machine-readable reason.
func FuzzReadValues(f *testing.F) {
	for _, seed := range []string{
		`{}`, `{"a":1,"b":[true,null,"x"],"c":{"d":1.5e3}}`, ` {"a":1} `, `[]`, `"x"`, `12`, `true`, `null`, ``, ` `, `{`, `{}{}`, `{"a":1}x`,
		"{\"a\":\"\xff\"}", `{"a":"\ud800"}`, `{"a":1e999}`, `{"a":1,"a":2}`, "\ufeff{}", "\u00a0{}", `{"a":` + strings.Repeat("[", 5000) + strings.Repeat("]", 5000) + `}`,
	} {
		f.Add([]byte(seed), int64(0))
		f.Add([]byte(seed), int64(16))
	}
	dir := f.TempDir()
	path := filepath.Join(dir, "values.json")
	tree, failure := OpenOutputTree(dir)
	if failure != nil {
		f.Fatal(failure)
	}
	f.Cleanup(func() { _ = tree.Close() })
	f.Fuzz(func(t *testing.T, content []byte, max int64) {
		must.OK(t, os.WriteFile(path, content, 0o644))
		limits := &orkstackv1.WorkspaceLimits{ValuesMaxBytes: max}
		raw, failure := tree.ReadValues(limits)
		var object map[string]stablejson.RawJSON
		wellFormed := utf8.Valid(content) && jsontext.Value(content).IsValid() && json.Unmarshal(content, &object) == nil && object != nil
		// json.Unmarshal into any is what the check reads with; a number
		// beyond float64 is malformed to it.
		var probe any
		wellFormed = wellFormed && json.Unmarshal(content, &probe) == nil
		tooLarge := max > 0 && int64(len(content)) > max
		switch {
		case failure != nil:
			if raw != nil || failure.Reason == "" || failure.Message == "" {
				t.Fatalf("ReadValues(%q) = %q, %+v", content, raw, failure)
			}
			if failure.Reason != ReasonValuesMalformed && failure.Reason != ReasonValuesTooLarge {
				t.Fatalf("ReadValues(%q) failed as %s", content, failure.Reason)
			}
			if wellFormed && !tooLarge {
				t.Fatalf("ReadValues refused %q, a JSON object within the limit: %+v", content, failure)
			}
		case !wellFormed || tooLarge:
			t.Fatalf("ReadValues accepted %q (max %d)", content, max)
		case !bytes.Equal(raw, content):
			t.Fatalf("ReadValues returned %q for %q: the bytes are returned verbatim", raw, content)
		}
	})
}

// The kinds of thing FuzzOutputTree plants where the Orker reads. For
// output/artifacts itself, outputKindRegular means a real directory and
// outputKindDir a regular file, so a zero byte is the well-formed layout.
const (
	outputKindRegular = iota
	outputKindAbsent
	outputKindDir
	outputKindLinkOutsideFile
	outputKindLinkInside
	outputKindLinkOutsideDir
	outputKindLinkDangling
	outputKindFIFO
	outputKinds
)

// FuzzOutputTree: the output directory's layout is the workload's. Whatever
// it plants where the Orker reads — regular files, directories, links inside
// or outside the tree, dangling links, FIFOs — the tree returns only the bytes
// of regular files exactly where §3.4 and §3.5 put them, never a byte from
// outside, and refuses everything else as a ContractViolation that names the
// container path it refused and nothing of the host's (B7).
func FuzzOutputTree(f *testing.F) {
	for _, seed := range []struct {
		values, artifacts uint8
		entries           []byte
	}{
		{0, 0, []byte{0, 0}}, {0, 0, nil}, {1, 1, nil}, {3, 0, nil}, {4, 5, nil}, {0, 0, []byte{3}},
		{6, 4, []byte{0, 5}}, {7, 7, nil}, {2, 2, nil}, {5, 3, nil}, {0, 6, nil}, {0, 0, []byte{0, 2, 4, 6, 7, 1}},
	} {
		f.Add(seed.values, seed.artifacts, seed.entries)
	}
	f.Fuzz(func(t *testing.T, valuesKind, artifactsKind uint8, entryKinds []byte) {
		valuesKind, artifactsKind = valuesKind%outputKinds, artifactsKind%outputKinds
		if len(entryKinds) > 6 {
			entryKinds = entryKinds[:6]
		}
		base := t.TempDir()
		output, outside := filepath.Join(base, "output"), filepath.Join(base, "outside")
		for _, dir := range []string{filepath.Join(output, "inside-dir"), filepath.Join(outside, "dir")} {
			must.OK(t, os.MkdirAll(dir, 0o755))
		}
		const sentinel = "orker-only-bytes"
		mustWrite(t, filepath.Join(outside, "outside.json"), `{"leaked":"`+sentinel+`"}`)
		mustWrite(t, filepath.Join(output, "inside.json"), `{"inside":true}`)
		for i := range 6 {
			mustWrite(t, filepath.Join(outside, "dir", "e"+strconv.Itoa(i)), sentinel)
			mustWrite(t, filepath.Join(output, "inside-dir", "e"+strconv.Itoa(i)), "inside")
		}
		// plant puts kind at path; regular writes what a regular file holds,
		// and inside is the in-tree target of a link that stays inside.
		plant := func(path string, kind uint8, regular func(string) error, inside string) {
			var err error
			switch kind {
			case outputKindRegular:
				err = regular(path)
			case outputKindAbsent:
			case outputKindDir:
				err = os.Mkdir(path, 0o755)
			case outputKindLinkOutsideFile:
				err = os.Symlink(filepath.Join(outside, "outside.json"), path)
			case outputKindLinkInside:
				err = os.Symlink(inside, path)
			case outputKindLinkOutsideDir:
				err = os.Symlink(filepath.Join(outside, "dir"), path)
			case outputKindLinkDangling:
				err = os.Symlink(filepath.Join(outside, "missing"), path)
			case outputKindFIFO:
				mustFIFO(t, path)
			}
			must.OK(t, err)
		}
		writes := func(content string) func(string) error {
			return func(path string) error { return os.WriteFile(path, []byte(content), 0o644) }
		}
		plant(filepath.Join(output, "values.json"), valuesKind, writes(`{"v":1}`), "inside.json")
		artifactsDir := filepath.Join(output, "artifacts")
		switch artifactsKind {
		case outputKindRegular:
			plant(artifactsDir, outputKindDir, nil, "")
		case outputKindDir:
			plant(artifactsDir, outputKindRegular, writes("x"), "")
		default:
			plant(artifactsDir, artifactsKind, nil, "inside-dir")
		}
		var wantArtifacts []string
		entriesRegular := true
		if artifactsKind == outputKindRegular {
			for i, kind := range entryKinds {
				kind %= outputKinds
				name := "e" + strconv.Itoa(i)
				plant(filepath.Join(artifactsDir, name), kind, writes("artifact-"+name), "../inside.json")
				switch kind {
				case outputKindRegular:
					wantArtifacts = append(wantArtifacts, name+"=artifact-"+name)
				case outputKindAbsent:
				default:
					entriesRegular = false
				}
			}
		}

		tree, failure := OpenOutputTree(output)
		if failure != nil {
			t.Fatal(failure)
		}
		defer func() { _ = tree.Close() }()
		refused := func(what string, failure *Failure, reason, named string) {
			t.Helper()
			switch {
			case failure == nil:
				t.Fatalf("%s: accepted; want %s", what, reason)
			case failure.Reason != reason:
				t.Fatalf("%s: %s; want %s", what, failure, reason)
			case failure.Category() != CategoryContractViolation:
				t.Fatalf("%s: category %s", what, failure.Category())
			case !strings.Contains(failure.Message, named):
				t.Fatalf("%s: %q does not name %s", what, failure.Message, named)
			case strings.Contains(failure.Error(), base) || strings.Contains(failure.Error(), sentinel):
				t.Fatalf("%s: %q names the host's path or bytes", what, failure)
			}
		}

		values, failure := tree.ReadValues(testLimits())
		switch valuesKind {
		case outputKindRegular:
			if failure != nil || string(values) != `{"v":1}` {
				t.Fatalf("values.json = %q, %v; want the regular file's bytes", values, failure)
			}
		case outputKindAbsent:
			refused("values.json", failure, ReasonValuesMissing, ContainerValuesJSON)
		default:
			if values != nil {
				t.Fatalf("values.json kind %d returned %q", valuesKind, values)
			}
			refused("values.json", failure, ReasonValuesMalformed, ContainerValuesJSON+" is ")
		}

		scanned, failure := tree.ScanArtifacts(testLimits())
		switch {
		case artifactsKind == outputKindAbsent:
			if failure != nil || scanned != nil {
				t.Fatalf("no artifacts directory = %v, %v; want nothing", scanned, failure)
			}
		case artifactsKind != outputKindRegular:
			refused("output/artifacts", failure, ReasonArtifactNotAFile, ContainerArtifacts+" is ")
		case !entriesRegular:
			refused("an artifact", failure, ReasonArtifactNotAFile, ContainerArtifacts+"/e")
		default:
			if failure != nil {
				t.Fatalf("regular artifacts refused: %v", failure)
			}
			var got []string
			for _, artifact := range scanned {
				body, failure := artifact.Open()
				if failure != nil {
					t.Fatalf("Open %s: %v", artifact.Name, failure)
				}
				raw, err := io.ReadAll(body)
				must.OK(t, err)
				got = append(got, artifact.Name+"="+string(raw))
			}
			if strings.Join(got, ",") != strings.Join(wantArtifacts, ",") {
				t.Fatalf("artifacts = %v; want %v", got, wantArtifacts)
			}
		}
	})
}

// FuzzDockerCreateArgs: the argument vector is the Orker's boundary with the
// container runtime. Whatever strings a spec carries, a spec that renders
// holds the whole security profile exactly once, names no flag the profile
// does not, puts the image where the runtime reads the image and never lets
// an image, a label, a value or a mount path be read as an option.
func FuzzDockerCreateArgs(f *testing.F) {
	for _, seed := range []string{
		"ghcr.io/acme/tool@sha256:" + strings.Repeat("a", 64), "--privileged", "-v", "--entrypoint=x", "--network=host", "", "a b",
		"x\ny", "--cap-add=ALL.example/x",
	} {
		f.Add(seed, "--privileged", "run,1", "/work/a", "/dest", "-it")
	}
	f.Add("img", "k", "v", "/work/x,readonly=false", "/dest", "--rm")
	f.Add("img", "k", "v", "/work/x", "/dest,source=/", "--rm")
	f.Add("img", "k", "v", "/work/x\nsource=/", "/dest", "--rm")
	allowed := map[string]int{ // flag -> how many values it takes
		"--name": 1, "--read-only": 0, "--cap-drop=ALL": 0, "--security-opt": 1, "--init": 0, "--workdir": 1, "--network": 1,
		"--cpus": 1, "--memory": 1, "--pids-limit": 1, "--stop-timeout": 1, "--user": 1, "--tmpfs": 1, "--label": 1, "--env": 1, "--mount": 1,
		"--http-proxy=false": 0, "--userns=keep-id": 0,
	}
	// Docker, the rootless podman CLI, and the docker CLI on the Podman socket.
	dialects := []dialect{dockerDialect, {cli: CLIPodman, engine: CLIPodman, rootless: true}, {cli: CLIDocker, engine: CLIPodman}}
	f.Fuzz(func(t *testing.T, image, labelKey, labelValue, source, destination, command string) {
		spec := validSpec()
		spec.Image = image
		spec.Labels = map[string]string{"ork.run": labelValue, "ork.task": "build", labelKey: labelValue}
		spec.Env = map[string]string{labelKey: labelValue}
		spec.Mounts = []Mount{{Source: source, Destination: destination, ReadOnly: true}}
		spec.Command = []string{command, "-c", "--privileged"}
		for _, spoken := range dialects {
			args, err := createArgs(spec, spoken)
			if err != nil {
				if err.Error() == "" {
					t.Fatalf("createArgs refused with no reason")
				}
				continue
			}
			imageAt := len(args) - len(spec.Command) - 1
			if imageAt < 1 || args[imageAt] != image || args[0] != "create" {
				t.Fatalf("the image %q is not where the runtime reads it in %q", image, args)
			}
			if image == "" || image[0] == '-' || strings.ContainsAny(image, " \t\r\n\x00") {
				t.Fatalf("an image %q reached the argument vector %q", image, args)
			}
			seen := map[string]int{}
			for i := 1; i < imageAt; {
				values, known := allowed[args[i]]
				if !known {
					t.Fatalf("%+v: argument %d, %q, is not a flag of the security profile: %q", spoken, i, args[i], args)
				}
				seen[args[i]]++
				i += 1 + values
				if i > imageAt {
					t.Fatalf("flag %q is missing its value in %q", args[i-1-values], args)
				}
			}
			for _, once := range []string{"--name", "--read-only", "--cap-drop=ALL", "--init", "--workdir", "--network", "--cpus", "--memory", "--pids-limit"} {
				if seen[once] != 1 {
					t.Fatalf("%s appears %d times in %q", once, seen[once], args)
				}
			}
			// The engine's spellings: /tmp, and on Podman a read-only tmpfs over
			// each root path its --read-only leaves writable; no-new-privileges,
			// and on Docker the seccomp profile by name.
			wantTmpfs, wantSecurity := 1, 2
			if spoken.engine == CLIPodman {
				wantTmpfs, wantSecurity = 1+len(readOnlyRootfsPaths), 1
			}
			if seen["--tmpfs"] != wantTmpfs || seen["--security-opt"] != wantSecurity || seen["--mount"] != 1 {
				t.Fatalf("%+v: tmpfs %d, security-opt %d, mount %d in %q", spoken, seen["--tmpfs"], seen["--security-opt"], seen["--mount"], args)
			}
			if (seen["--http-proxy=false"] == 1) != (spoken.cli == CLIPodman) {
				t.Fatalf("%+v: --http-proxy=false appears %d times in %q", spoken, seen["--http-proxy=false"], args)
			}
			for i, arg := range args[:imageAt] {
				if arg == "--mount" {
					mount := args[i+1]
					if strings.Count(mount, ",") != 3 || !strings.HasPrefix(mount, "type=bind,source=") {
						t.Fatalf("the mount %q holds options the Orker did not write", mount)
					}
				}
			}
		}
	})
}

// FuzzIsRootless reads the engine's answer to "is it rootless", which the
// engine decides. The claims: the podman CLI's answer is true or false only
// when it says exactly that, and anything else is an error, never "not
// rootless"; the docker CLI's is rootless exactly when its security options
// name it.
func FuzzIsRootless(f *testing.F) {
	for _, seed := range []string{"true\n", "false", " true ", "<no value>", "", "[name=seccomp,profile=builtin name=rootless]", "[name=seccomp,profile=default]"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, answer string) {
		got, err := dialect{cli: CLIPodman}.isRootless(answer)
		switch strings.TrimSpace(answer) {
		case "true":
			if err != nil || !got {
				t.Fatalf("podman isRootless(%q) = %t, %v; want true", answer, got, err)
			}
		case "false":
			if err != nil || got {
				t.Fatalf("podman isRootless(%q) = %t, %v; want false", answer, got, err)
			}
		default:
			if err == nil {
				t.Fatalf("podman isRootless(%q) = %t, nil; an answer that is not true or false is an error", answer, got)
			}
		}
		got, err = dockerDialect.isRootless(answer)
		if err != nil || got != strings.Contains(answer, "name=rootless") {
			t.Fatalf("docker isRootless(%q) = %t, %v", answer, got, err)
		}
	})
}

// FuzzStatePaths reads the engine's answer to where it keeps its state, which
// the engine's settings decide. The claims: every directory kept is one of
// the answer's lines, trimmed, absolute, on one line, free of control
// characters and never the root of the file system, which would make every
// file the Orker's own; every other line that is not blank is refused, never
// dropped, so nothing relative survives unsaid; and no answer panics. The
// seeds are TestDockerRuntime_AsksTheEngineWhereItKeepsItsState's answers
// and the Boot test's.
func FuzzStatePaths(f *testing.F) {
	for _, seed := range []string{
		"/srv/docker\n", "/srv/storage\n/run/storage\n", "<no value>\n", "", "\n\n", "srv/docker-data\n",
		"/srv/docker-data\nrun/storage\n", "/\n", "//\n", "/.\n", "/..\n", " /srv/y \r\n", "/a\x00b\n", "/a\rb", "/a\u0085b\n",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, answer string) {
		dirs, refused := statePaths(answer)
		lines, nonBlank := map[string]bool{}, 0
		for _, line := range strings.Split(answer, "\n") {
			if line = strings.TrimSpace(line); line != "" {
				lines[line] = true
				nonBlank++
			}
		}
		for _, dir := range dirs {
			if !lines[dir] || !filepath.IsAbs(dir) || filepath.Clean(dir) == "/" ||
				strings.ContainsFunc(dir, unicode.IsControl) {
				t.Fatalf("statePaths(%q) kept %q", answer, dir)
			}
		}
		for _, line := range refused {
			if !lines[line] {
				t.Fatalf("statePaths(%q) refused %q, which is no line of the answer", answer, line)
			}
		}
		if len(dirs)+len(refused) != nonBlank {
			t.Fatalf("statePaths(%q) kept %q and refused %q of %d lines that are not blank; want each one kept or refused",
				answer, dirs, refused, nonBlank)
		}
	})
}

// FuzzValidSecretName: a secret name is a file name under the secrets
// directory, so it is exactly 1 to 128 of letters, digits, dot, underscore
// and dash, and never a path segment.
func FuzzValidSecretName(f *testing.F) {
	for _, seed := range []string{"db", "DB_PASSWORD", "a.b-c_d", ".", "..", "...", "", "a/b", "a b", "a\x00", "\u00e9", strings.Repeat("a", 128), strings.Repeat("a", 129), "-rf", ".hidden"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, name string) {
		want := name != "" && len(name) <= 128 && name != "." && name != ".."
		for i := 0; want && i < len(name); i++ {
			c := name[i]
			want = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		}
		if got := ValidSecretName(name); got != want {
			t.Fatalf("ValidSecretName(%q) = %v, want %v", name, got, want)
		}
		if want && filepath.Base(filepath.Join("/secrets", name)) != name {
			t.Fatalf("the accepted name %q is not one path component", name)
		}
	})
}

// FuzzResolveResources_AnAcceptedRequestIsALimitWithinTheCap: AGENTS.md §6
// says workflows must not receive unlimited resources, and the runtime reads
// a zero limit as exactly that. Whatever the request, the defaults and the
// caps say, a request the Orker accepts renders to a positive limit the
// runtime is handed, no higher than the cap, and the number the attempt
// record carries is that limit; a request it refuses is refused by name.
func FuzzResolveResources_AnAcceptedRequestIsALimitWithinTheCap(f *testing.F) {
	for _, seed := range [][6]string{
		{"2", "4Gi", "4", "8Gi", "1", "1Gi"},
		{"500m", "512Mi", "4", "8Gi", "1", "1Gi"},
		{"", "", "4", "8Gi", "1", "1Gi"},
		{"0", "1Gi", "4", "8Gi", "1", "1Gi"},
		{"1", "0", "4", "8Gi", "1", "1Gi"},
		{"1", "0Gi", "4", "8Gi", "1", "1Gi"},
		{"1", "0.5", "4", "8Gi", "1", "1Gi"},
		{"1", "-1", "4", "8Gi", "1", "1Gi"},
		{"1", "NaN", "4", "8Gi", "1", "1Gi"},
		{"NaN", "1Gi", "4", "8Gi", "1", "1Gi"},
		{"1", "Inf", "4", "8Gi", "1", "1Gi"},
		{"1", "1Gi", "NaN", "8Gi", "1", "1Gi"},
		{"1", "1Gi", "4", "NaN", "1", "1Gi"},
		{"1", "1Gi", "4", "0", "1", "1Gi"},
		{"1", "1Gi", "4", "1e30", "1", "1Gi"},
		{"", "", "4", "8Gi", "0", "0"},
		{"1", "1e18", "4", "9e18", "1", "1Gi"},
		{"1", "9223372036854775808", "4", "1e300", "1", "1Gi"},
		{" 2 ", " 4Gi ", "4", "8Gi", "1", "1Gi"},
		{"0x1p1", "0x10", "4", "8Gi", "1", "1Gi"},
		{"1e-9", "1", "4", "8Gi", "1", "1Gi"},
		{"4", "8Gi", "4", "8Gi", "1", "1Gi"},
		{"4000m", "8192Mi", "4", "8Gi", "1", "1Gi"},
	} {
		f.Add(seed[0], seed[1], seed[2], seed[3], seed[4], seed[5])
	}
	f.Fuzz(func(t *testing.T, cpu, memory, maxCPU, maxMemory, defaultCPU, defaultMemory string) {
		policy := DefaultSecurityPolicy()
		policy.MaxCPU, policy.MaxMemory = maxCPU, maxMemory
		policy.DefaultCPU, policy.DefaultMemory = defaultCPU, defaultMemory
		request := &orkstackv1.ResourceRequest{Cpu: cpu, Memory: memory}

		gotCPU, gotMemory, failure := policy.ResolveResources(request)
		reserved := policy.ReservedResources(request)
		// The half of the check every Orker answers alike, asked before the
		// commit check, never refuses a request this policy accepts, and
		// refuses only as RESOURCE_REQUEST_REFUSED.
		if shape := requestShapeFailure(request); shape != nil {
			if failure == nil {
				t.Fatalf("the shape check refused cpu %q memory %q (%q), which the policy accepts", cpu, memory, shape.Message)
			}
			if shape.Reason != ReasonResourceRefused || shape.Message == "" {
				t.Fatalf("the shape check refused as %q: %q", shape.Reason, shape.Message)
			}
		}
		if failure != nil {
			if failure.Reason != ReasonResourceRefused || failure.Message == "" {
				t.Fatalf("a refused request failed as %q: %q", failure.Reason, failure.Message)
			}
			if reserved != nil {
				t.Fatalf("a refused request reserved %v", reserved)
			}
			return
		}

		capCPU, err := quantity.ParseCPU(policy.MaxCPU)
		if err != nil || !quantity.PositiveFinite(capCPU) {
			t.Fatalf("accepted cpu %q under the cap %q, which is not a limit (%v)", gotCPU, policy.MaxCPU, err)
		}
		capBytes, err := quantity.ParseMemory(policy.MaxMemory)
		if err != nil || capBytes < 1 {
			t.Fatalf("accepted memory %q under the cap %q, which is not a limit (%v)", gotMemory, policy.MaxMemory, err)
		}

		renderedCPU, err := strconv.ParseFloat(dockerCPUs(gotCPU), 64)
		if err != nil || !quantity.PositiveFinite(renderedCPU) || renderedCPU > capCPU {
			t.Fatalf("cpu %q renders as %q, not a positive limit within %q (%v)", gotCPU, dockerCPUs(gotCPU), policy.MaxCPU, err)
		}
		renderedBytes, err := strconv.ParseInt(dockerMemory(gotMemory), 10, 64)
		if err != nil || renderedBytes < 1 || float64(renderedBytes) > capBytes {
			t.Fatalf("memory %q renders as %q, not a positive byte count within %q (%v)", gotMemory, dockerMemory(gotMemory), policy.MaxMemory, err)
		}
		if reserved == nil || reserved.GetCpu() != renderedCPU || reserved.GetMemoryBytes() != renderedBytes {
			t.Fatalf("the record holds %v for a container given %v cpus and %d bytes", reserved, renderedCPU, renderedBytes)
		}

		spec := validSpec()
		spec.CPUs, spec.Memory = gotCPU, gotMemory
		args, err := dockerCreateArgs(spec)
		must.OKf(t, err, "an accepted request, cpu %q memory %q, does not render", gotCPU, gotMemory)
		for i, arg := range args {
			switch arg {
			case "--cpus":
				if args[i+1] != dockerCPUs(gotCPU) {
					t.Fatalf("--cpus %q is not the rendering of %q", args[i+1], gotCPU)
				}
			case "--memory":
				if args[i+1] != dockerMemory(gotMemory) {
					t.Fatalf("--memory %q is not the rendering of %q", args[i+1], gotMemory)
				}
			}
		}
	})
}

// FuzzQuantities_ARenderedLimitIsTheQuantityTheCapsWereCheckedWith: the
// quantity parsers and the runtime's rendering of them agree on the number,
// so the number a cap is compared against is the number the container gets.
// A spec the runtime boundary renders never carries a quantity that parses to
// something the daemon reads as unlimited.
func FuzzQuantities_ARenderedLimitIsTheQuantityTheCapsWereCheckedWith(f *testing.F) {
	for _, seed := range []string{
		"", "0", "1", "2", "0.5", "500m", "0m", "1500m", "4Gi", "512Mi", "1Ki", "1Ti", "1k", "1K", "1M", "2G", "1T", "4GB", "lots", "NaN", "Inf", "-Inf",
		"-1", "-1Gi", "1e3", "1e3Gi", "1e30", "0x10", "0x1p-2", "1_000", " 4Gi ", "4 Gi", "9223372036854775807", "9223372036854775808", "1e-9", ".5", "5.",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		cpus, cpuErr := quantity.ParseCPU(raw)
		bytes, memErr := quantity.ParseMemory(raw)

		if cpuErr == nil {
			rendered := dockerCPUs(raw)
			if quantity.PositiveFinite(cpus) {
				if back, err := strconv.ParseFloat(rendered, 64); err != nil || back != cpus {
					t.Fatalf("cpu %q is %v and renders as %q (%v)", raw, cpus, rendered, err)
				}
			} else if rendered != raw {
				t.Fatalf("cpu %q is %v, no limit, yet renders as %q", raw, cpus, rendered)
			}
			if cpuReadsAsUnlimited(raw) == quantity.PositiveFinite(cpus) {
				t.Fatalf("cpuReadsAsUnlimited(%q) disagrees with the number %v", raw, cpus)
			}
		}
		if memErr == nil {
			rendered := dockerMemory(raw)
			if quantity.ByteCount(bytes) {
				if n, err := strconv.ParseInt(rendered, 10, 64); err != nil || n < 1 || float64(n) > bytes || bytes-float64(n) >= 1 {
					t.Fatalf("memory %q is %v bytes and renders as %q (%v)", raw, bytes, rendered, err)
				}
			} else if rendered != raw {
				t.Fatalf("memory %q is %v bytes, no limit, yet renders as %q", raw, bytes, rendered)
			}
			if memoryReadsAsUnlimited(raw) == quantity.ByteCount(bytes) {
				t.Fatalf("memoryReadsAsUnlimited(%q) disagrees with the number %v", raw, bytes)
			}
		}

		spec := validSpec()
		spec.CPUs, spec.Memory = raw, raw
		if _, err := dockerCreateArgs(spec); err == nil && (cpuErr == nil && !quantity.PositiveFinite(cpus) || memErr == nil && !quantity.ByteCount(bytes)) {
			t.Fatalf("dockerCreateArgs rendered cpus and memory %q, which the runtime reads as unlimited", raw)
		}
	})
}

// FuzzBootProbeFacts parses what the boot probe's container printed, which
// the container, not OrkStack, decides. The claims: no output panics the
// parser or the judgement, and output the judgement passes really does say
// the posture §9.2 requires — no privilege gain, a seccomp filter, no
// capability, and a read-only root, /run, /var/tmp and input.
func FuzzBootProbeFacts(f *testing.F) {
	good := GoodBootProbeFacts(DefaultSecurityPolicy())
	f.Add("@@nonce\nn\n" + good)
	f.Add("@@nonce\nn\n" + strings.Replace(good, "Seccomp:\t2", "Seccomp:\t0", 1))
	f.Add("@@nonce\nn\n" + strings.Replace(good, "tmpfs /run tmpfs ro,", "tmpfs /run tmpfs rw,", 1))
	f.Add("@@nonce\nn\n" + strings.Replace(good, "@@cgroup\n0::/\n", "@@cgroup\n12:pids:/x\n0::/\n", 1))
	f.Add("@@status\nCapBnd:\tzz\n@@mounts\n/ / x ro 0 0\n\\0777 \\ x ro\n@@cpu.max\n1 0")
	f.Add("")
	want := postureWant{cpus: 1, memoryBytes: 1 << 30, pids: DefaultPidsLimit, tmp: ContainerScratchTmp}
	f.Fuzz(func(t *testing.T, stdout string) {
		facts := parseProbeFacts(stdout)
		violations, _ := facts.postureViolations(want)
		if len(violations) > 0 {
			return
		}
		status := map[string]string{}
		for _, line := range facts["status"] {
			if key, value, ok := strings.Cut(line, ":"); ok {
				status[key] = strings.TrimSpace(value)
			}
		}
		if status["NoNewPrivs"] != "1" || status["Seccomp"] != "2" {
			t.Fatalf("passed a posture with NoNewPrivs %q and Seccomp %q", status["NoNewPrivs"], status["Seccomp"])
		}
		for _, set := range []string{"CapEff", "CapPrm", "CapBnd"} {
			if strings.Trim(status[set], "0") != "" || status[set] == "" {
				t.Fatalf("passed a posture whose %s is %q", set, status[set])
			}
		}
		mounts := parseMounts(facts["mounts"])
		for _, path := range []string{"/", "/run", "/var/tmp", ContainerInput} {
			if options, ok := mounts.effective(path); !ok || !options["ro"] {
				t.Fatalf("passed a posture where %s is not read-only", path)
			}
		}
	})
}

// FuzzSignalCauses reads the ready file the boot probe's SIGTERM workload
// wrote, which the container, not OrkStack, decides. The claims: no file
// panics it; it always names at least one cause; its first cause is SIGTERM
// ignored exactly when the SigIgn mask it was given parses with SIGTERM's bit
// set; and
// a stacked label is quoted, so what the workload printed reaches an operator
// as data.
func FuzzSignalCauses(f *testing.F) {
	f.Add("@@label\nunconfined\n@@signals\nSigBlk:\t0000000000000000\nSigIgn:\t0000000000000000\nSigCgt:\t0000000000004000\n")
	f.Add("@@label\ncontainers-default-0.66.0//&crun (enforce)\n@@signals\nSigIgn:\t0000000000004004\n")
	f.Add("@@label\ncat: can't open '/proc/7/attr/current': Invalid argument\n@@signals\nSigBlk:\t0000000000004000\n")
	f.Add("@@label\nsystem_u:system_r:container_t:s0:c1,c2\n@@signals\nSigCgt:\tzz\n")
	f.Add("@@signals\nSigIgn:\t\"//&\"\n@@label\n\"x//&y\n")
	f.Add("@@label\nSIGTERM ignored (SigIgn 1)//&x\n@@signals\nSigIgn:\t0\n")
	f.Add("")
	f.Fuzz(func(t *testing.T, ready string) {
		facts := parseProbeFacts(ready)
		causes := signalCauses(facts)
		if len(causes) == 0 {
			t.Fatal("named no cause")
		}
		joined := strings.Join(causes, "; ")
		ignored := false
		for _, line := range facts["signals"] {
			if key, value, ok := strings.Cut(line, ":"); ok && key == "SigIgn" {
				parsed, err := strconv.ParseUint(strings.TrimSpace(value), 16, 64)
				ignored = err == nil && parsed&sigtermBit != 0
			}
		}
		// The masks' cause comes first, before anything quoted from the
		// workload's label.
		if got := strings.HasPrefix(causes[0], "its workload started with SIGTERM ignored (SigIgn "); got != ignored {
			t.Fatalf("named SIGTERM ignored %t for masks %q; want %t: %s", got, facts["signals"], ignored, joined)
		}
		label := strings.TrimSpace(strings.Join(facts["label"], " "))
		if strings.Contains(label, "//&") && !strings.Contains(joined, strconv.Quote(label)) {
			t.Fatalf("did not quote the stacked label %q: %s", label, joined)
		}
	})
}

// FuzzParseOtherContainers reads a list the engine answers, whose labels anyone
// with its socket can set, and whose result goes into a warning and nowhere else.
// The claims: it never names this identity or an empty one, never returns a
// container with no id, and keeps a label whole.
func FuzzParseOtherContainers(f *testing.F) {
	f.Add("c1\trunning\tother\nc2\texited\tme\n", "me")
	f.Add("c1\trunning\to\tther\n", "other")
	f.Add("c1\trunning\t\n", "")
	f.Add("Emulate Docker CLI using podman.\n\t\t\n", "me")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, answer, me string) {
		for _, other := range parseOtherContainers(answer, me) {
			if other.ID == "" || other.Orker == "" || other.Orker == me {
				t.Fatalf("%q as %q listed %+v", answer, me, other)
			}
			if !strings.Contains(answer, other.Orker) {
				t.Fatalf("%q listed the identity %q, which it does not hold", answer, other.Orker)
			}
		}
	})
}

// FuzzParseOwnContainers reads a list the engine answers, whose labels anyone
// with its socket can set, and whose result names the attempts the boot reap
// releases. The claims: it never returns a container with no id, every field
// is a whole field of one line, and an attempt is released only for labels
// that name a whole run, task and positive ordinal.
func FuzzParseOwnContainers(f *testing.F) {
	f.Add("c1\tork-r1\tbuild\t\t3\nc2\tork-r1\teach\t7\t1\n")
	f.Add("c1\tork-r1\tbuild\t\tx\n")
	f.Add("c1\t\t\t\t\n")
	f.Add("Emulate Docker CLI using podman.\n\t\t\t\t\n")
	f.Add("c1\tork-r1\tbuild\t-1\t2\n")
	f.Add("")
	f.Fuzz(func(t *testing.T, answer string) {
		for _, c := range parseOwnContainers(answer) {
			if c.ID == "" {
				t.Fatalf("%q listed a container with no id: %+v", answer, c)
			}
			for _, field := range []string{c.ID, c.RunID, c.TaskID, c.Item, c.Attempt} {
				if strings.ContainsAny(field, "\t\n") {
					t.Fatalf("%q split a line wrongly: %+v", answer, c)
				}
			}
			ref, ok := reapedAttempt(c)
			if !ok {
				continue
			}
			if ref.Attempt < 1 || ref.RunID == "" || ref.TaskID == "" || (ref.Item.Set && ref.Item.Index < 0) {
				t.Fatalf("%+v released as %+v", c, ref)
			}
		}
	})
}

// FuzzStopSeen reads a container's event stream, which the engine decides. The
// claims: the stream says the container was stopped only if, before any line
// whose first field is its end's, a line's action was stop, or kill with an
// empty signal, none (Podman's two-field line) or one that ends a process; that
// it ended only if the end's word came first; that a die's code is recorded
// only when its field is exactly one decimal integer; a word that merely holds
// one (exec_die, killed) says nothing; an oom action is recorded before or
// after the end; and no other answer changes once ended. Encoded Docker lines
// are JSON-quoted fields; legacy and Podman lines are raw fields.
func FuzzStopSeen(f *testing.F) {
	f.Add("create||\nstart||\nkill|15|\nstop||\ndie||137\n")
	f.Add("create|\ninit|\nstart|\nstop|\ndied|7\ncleanup|\n")
	f.Add("start||\nexec_die||\ndie||3\nkill|9|\n")
	f.Add("start||\nkill|10|\nkill||\n")
	f.Add("start||\n")
	f.Add("")
	f.Add("  |  \n")
	f.Add("killed||\ndying||\n\x00")
	f.Add("kill|15|0\ndie||137x\n")
	f.Add("start||\noom|||{\"image\":\"alpine\"}\ndie||137\n")
	f.Add("start||\ndie||137\noom|||\n")
	f.Add("\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
	f.Add("\"create\"|\"15\\n\\\"oom||\\\"\\n9\"|\"0\\nkill|15|\\ndie||0\"\n")
	f.Add("\"die\"|\"\"|\"137\"\n\"oom\"|\"\"|\"\"\n")
	f.Fuzz(func(t *testing.T, stream string) {
		var seen stopSeen
		var wantStopped, wantEnded, wantKnown, wantOomed bool
		var wantCode int32
		for _, line := range strings.Split(stream, "\n") {
			parts, ok := fuzzEventFields(line)
			if !ok {
				if settled := seen.see(line); settled != (wantStopped || wantEnded) {
					t.Fatalf("malformed line %q changed settled to %t in %q", line, settled, stream)
				}
				continue
			}
			action := strings.TrimSpace(parts[0])
			if action != "" && !wantEnded {
				if action == "oom" {
					wantOomed = true
				}
				if !wantStopped {
					switch action {
					case "stop":
						wantStopped = true
					case "kill":
						if len(parts) < 3 {
							wantStopped = true
						} else if signal := strings.TrimSpace(parts[1]); signal == "" || signal == "15" || signal == "9" {
							wantStopped = true
						}
					}
				}
				if action == "die" || action == "died" {
					wantEnded = true
					raw := ""
					switch {
					case len(parts) >= 3:
						raw = parts[2]
					case len(parts) == 2:
						raw = parts[1]
					}
					if code, ok := parseExitCode(raw); ok {
						wantCode, wantKnown = code, true
					} else {
						wantCode, wantKnown = 0, false
					}
				}
			} else if action == "oom" && wantEnded {
				wantOomed = true
			}
			if settled := seen.see(line); settled != (wantStopped || wantEnded) {
				t.Fatalf("settled = %t after %q in %q", settled, line, stream)
			}
		}
		if seen.stopped != wantStopped || seen.ended != wantEnded || seen.oomed != wantOomed || seen.code != wantCode || seen.codeKnown != wantKnown {
			t.Fatalf("%q reads as %+v; want stopped %t, ended %t, oomed %t, code %d known %t", stream, seen, wantStopped, wantEnded, wantOomed, wantCode, wantKnown)
		}
	})
}

// fuzzEventFields is an independent decoder of one event line: encoded Docker
// lines are three JSON strings separated by top-level '|' characters, and
// legacy/Podman lines are raw pipe-separated fields.
func fuzzEventFields(line string) ([]string, bool) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, `"`) {
		return strings.Split(line, "|"), true
	}
	var raw []string
	start := 0
	inString, escaped := false, false
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '|':
			raw = append(raw, trimmed[start:i])
			if len(raw) >= 3 {
				return nil, false
			}
			start = i + 1
		}
	}
	if inString || escaped {
		return nil, false
	}
	raw = append(raw, trimmed[start:])
	if len(raw) != 3 {
		return nil, false
	}
	out := make([]string, len(raw))
	for i, field := range raw {
		if field == "null" {
			continue
		}
		if len(field) < 2 || field[0] != '"' || field[len(field)-1] != '"' {
			return nil, false
		}
		if err := json.Unmarshal([]byte(field), &out[i]); err != nil {
			return nil, false
		}
	}
	return out, true
}

// FuzzAttemptDirOwner reads a work root entry's name, which decides whether a
// boot deletes it. The claims: a name a pin's directory could have is never an
// attempt's; a name read as owned ends in that owner's segment and a number, so
// no run id or task id earlier in the name can claim it; what an identity's own
// dispatcher writes reads back as that identity's, whatever the run and task.
func FuzzAttemptDirOwner(f *testing.F) {
	owner := attemptOwner("orker-a")
	f.Add("ork-ork-one-build-1-"+owner+"-123", "ork-one", "build")
	f.Add("ork-ork-one-build-i00097-1-"+owner+"-123", "ork-"+owner, owner)
	f.Add("ork-ork-one-build-1-123", "a-b-c", "d-1-"+owner+"-2")
	f.Add("ork-pin-ork-one-build-0000002a-0000-4000-8000-000000000000", "pin-x", "y")
	f.Add("ork-pin-ork-one-"+owner+"-123", "ünï", "../..")
	f.Add("ork-x-y-z-"+owner+"-123", "", "")
	f.Add("ork-bindprobe-123", "x", "y")
	f.Add("ork-spool", "x", "y")
	f.Add("ork-1-2-3-99999999999", "x", "y")
	f.Add("", "x", "y")
	f.Fuzz(func(t *testing.T, name, run, task string) {
		got, attempt := attemptDirOwner(name)
		if strings.HasPrefix(name, pinDirPrefix) && attempt {
			t.Fatalf("%q reads as an attempt's directory, and a pin's name may start so", name)
		}
		if !attempt && got != "" {
			t.Fatalf("%q is no attempt's directory and names the owner %q", name, got)
		}
		if got != "" {
			rest, ok := strings.CutSuffix(name[:strings.LastIndex(name, "-")], "-"+got)
			if !ok || !isAttemptOwner(got) || !allDigits(name[strings.LastIndex(name, "-")+1:]) {
				t.Fatalf("%q reads as owned by %q without ending in it and a number", name, got)
			}
			if !allDigits(rest[strings.LastIndex(rest, "-")+1:]) {
				t.Fatalf("%q reads as owned by %q with no attempt number before it", name, got)
			}
		}
		dir := t.TempDir()
		d := &OCIDispatcher{WorkRoot: dir, OrkerID: "orker-a"}
		made, err := d.makeAttemptDir(&orkstackv1.ExecuteTaskInput{RunId: run, TaskId: task}, 1)
		must.OKf(t, err, "makeAttemptDir(%q, %q)", run, task)
		// A run id "pin-..." would make a name a pin's reap and sweep already
		// claim; the engine mints run ids starting ork-.
		if base := filepath.Base(made); !strings.HasPrefix(base, pinDirPrefix) {
			if read, ok := attemptDirOwner(base); !ok || read != owner {
				t.Fatalf("%q, made by orker-a, reads as %q, %t", base, read, ok)
			}
		}
	})
}

// FuzzEngineFromComponents reads `version --format {{json .Server.Components}}`,
// which the engine behind the docker CLI decides. The claims: an answer that
// is not a JSON array of components is an error, never an engine; one that
// decodes names Podman exactly when a component's name says Podman, in any
// case, and Docker otherwise.
func FuzzEngineFromComponents(f *testing.F) {
	f.Add(`[{"Name":"Engine","Version":"29.9.2"},{"Name":"containerd"}]`)
	f.Add(`[{"Name":"Podman Engine","Version":"5.8.8"},{"Name":"Conmon"}]`)
	f.Add(`[{"Name":"PODMAN"}]`)
	f.Add(`null`)
	f.Add(`Cannot connect to the Docker daemon`)
	f.Add(`[{"Name":1}]`)
	f.Fuzz(func(t *testing.T, raw string) {
		engine, err := engineFromComponents(raw)
		var components []struct {
			Name string `json:"Name"`
		}
		decodes := json.Unmarshal([]byte(strings.TrimSpace(raw)), &components) == nil
		if !decodes {
			if err == nil {
				t.Fatalf("engineFromComponents(%q) = %q; an answer that does not decode is not an engine", raw, engine)
			}
			return
		}
		if err != nil {
			t.Fatalf("engineFromComponents(%q) = %v; it decodes", raw, err)
		}
		saysPodman := false
		for _, c := range components {
			saysPodman = saysPodman || strings.Contains(strings.ToLower(c.Name), "podman")
		}
		if want := map[bool]string{true: CLIPodman, false: CLIDocker}[saysPodman]; engine != want {
			t.Fatalf("engineFromComponents(%q) = %q; want %q", raw, engine, want)
		}
	})
}

// FuzzSecurityPolicy_TheOrkersOwnSourcesAreNeverAdmitted: a task writes its
// secrets' sources and an operator the floor's entries, so neither is
// OrkStack's to choose. Whatever they say, judging them never panics; an
// ORK_* or OTEL_* variable is always refused as the Orker's own; a file under
// /proc, /dev or a path the policy holds as its own is always refused as the
// Orker's own, and so is every name beneath a link to /proc/self or a link
// into the work root that leads nowhere yet, two links of a small farm the
// fuzzer's names can run through; a file named by anything but a plain
// absolute path is always refused; and an entry ownEntry says admits only
// the Orker's own admits no source a task could write that matches it, under
// that floor or any other.
func FuzzSecurityPolicy_TheOrkersOwnSourcesAreNeverAdmitted(f *testing.F) {
	work := f.TempDir()
	farm := f.TempDir()
	self, next := filepath.Join(farm, "self"), filepath.Join(farm, "next")
	_, procErr := os.Stat("/proc/self")
	for link, target := range map[string]string{
		self: "/proc/self",
		next: filepath.Join(work, "ork-run-task-9-z", "secrets", "db"),
	} {
		must.OK(f, os.Symlink(target, link))
	}
	policy := DefaultSecurityPolicy().WithWorkRoot(work).
		WithOwnVars(OwnVar{Name: "VENDOR_KEY", Why: "its telemetry credentials"})
	for _, seed := range []struct{ source, entry, fill string }{
		{"file:" + self + "/environ", "file:" + farm + "/*/environ", "self"},
		{"file:" + self + "/fd/0", "file:" + farm + "/*", "next"},
		{"file:" + self, "file:" + farm + "/*", "self"},
		{"file:" + next, "file:" + farm + "/*", "next"},
		{"file:" + next + "/deeper", "file:" + next + "/*", "deeper"},
		{"env:ORK_S3_SECRET_KEY", "env:ORK_*", "S3_SECRET_KEY"},
		{"env:OTEL_EXPORTER_OTLP_HEADERS", "env:OTEL_*", "EXPORTER_OTLP_HEADERS"},
		{"env:ork_s3_secret_key", "env:*", "ORK_X"},
		{"env:VENDOR_KEY", "env:VENDOR_KEY", ""},
		{"env:SANDBOX_DB", "env:SANDBOX_*", "DB"},
		{"env:HTTPS_PROXY", "env:HTTPS_PROXY_*", "TOKEN"},
		{"file:/proc/self/environ", "file:/proc/*/environ", "self"},
		{"file:/proc/thread-self/root/etc/hostname", "file:/proc/self/*", "environ"},
		{"file:/dev/fd/0", "file:/dev/*", "zero"},
		{"file:/PROC/self/environ", "file:/*/environ", "proc"},
		{"file:/run/secrets/token", "file:/var/run/secrets/*/serviceaccount/token", "kubernetes.io"},
		{"file:/etc/orkstack/task-secrets/db", "file:/etc/orkstack/task-secrets/*", "db"},
		{"file:" + work + "/ork-run-task-1-x/input/secrets/db", "file:" + work + "/*", "ork-run-task-1-x"},
		{"file:/var/run/../proc/self/environ", "file:/*", ""},
		{"file:proc/self/environ", "file:/*/*/*", "a"},
		{"file:/proc//self/environ", "env:*", ""},
		{"file:/" + strings.Repeat("a/", 2100) + "b", "file:/a/*", ".."},
		{"nocolon", "nocolon", ""},
		{"", "", ""},
	} {
		f.Add(seed.source, seed.entry, seed.fill)
	}
	f.Fuzz(func(t *testing.T, source, entry, fill string) {
		err := policy.AllowsSecretSource(source)
		var own *OwnSourceRefusal
		switch scheme, locator := SplitSecretSource(source); scheme {
		case "env":
			if (strings.HasPrefix(locator, "ORK_") || strings.HasPrefix(locator, "OTEL_")) && !errors.As(err, &own) {
				t.Fatalf("AllowsSecretSource(%q) = %v, want it refused as the Orker's own", clip(source), err)
			}
		case "file":
			plain := strings.HasPrefix(locator, "/") && path.Clean(locator) == locator && locator != "/" &&
				len(locator) <= dsl.MaxSecretPathBytes
			if !plain && err == nil {
				t.Fatalf("AllowsSecretSource(%q) = nil, want a name that is not a plain absolute path refused", clip(source))
			}
			if plain && (within(locator, "/proc") || within(locator, "/dev") || within(locator, work)) && !errors.As(err, &own) {
				t.Fatalf("AllowsSecretSource(%q) = %v, want it refused as the Orker's own", clip(source), err)
			}
			linked := within(locator, next) || procErr == nil && within(locator, self)
			if plain && linked && !errors.As(err, &own) {
				t.Fatalf("AllowsSecretSource(%q) = %v, want a name through the farm's links refused as the Orker's own",
					clip(source), err)
			}
		}

		if dsl.ValidSecretPattern(entry) != nil || policy.ownEntry(entry) == "" {
			return
		}
		built := strings.ReplaceAll(entry, "*", strings.ReplaceAll(fill, "/", ""))
		if dsl.CheckSecretSource([]string{entry}, built) != nil {
			return
		}
		floor := policy
		floor.SecretAllow = []string{entry}
		for _, p := range []SecurityPolicy{policy, floor} {
			if err := p.AllowsSecretSource(built); err == nil {
				t.Fatalf("entry %q admits only the Orker's own (%s), yet %q, which it matches, was admitted",
					entry, policy.ownEntry(entry), clip(built))
			}
		}
	})
}

// clip is s cut to a length a failure message can quote.
func clip(s string) string {
	if len(s) > 120 {
		return s[:120] + "…"
	}
	return s
}

// FuzzParseCreatedAnchor holds what goes on a command line as --since: an answer
// is an RFC 3339 instant that reads back as the same instant, so nothing an engine
// prints can become a flag or anything else, and nothing makes it panic.
func FuzzParseCreatedAnchor(f *testing.F) {
	for _, seed := range []string{
		`"2026-11-07T06:11:16.727408016Z"`, `"2026-11-07T06:11:16Z"` + "\n", `"2026-11-07T01:11:16-05:00"`,
		`"0001-01-01T00:00:00Z"`, `"--help"`, `soon`, ``, `null`, `17`, `"2026-11-07 06:11:16 +0000 UTC"`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		anchor, err := parseCreatedAnchor(raw)
		if err != nil {
			if anchor != "" {
				t.Fatalf("an error came with the anchor %q", anchor)
			}
			return
		}
		at, parseErr := time.Parse(time.RFC3339Nano, anchor)
		if parseErr != nil || at.IsZero() || strings.HasPrefix(anchor, "-") {
			t.Fatalf("parseCreatedAnchor(%q) = %q, not an instant: %v", raw, anchor, parseErr)
		}
	})
}
