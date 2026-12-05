package dsl

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// FuzzCheckSecretSource: the hand-written matcher behind a namespace's
// allowed_secrets and an Orker's secret floor is one rule: a source is
// permitted when a pattern of the same scheme matches its locator, "*"
// standing for any run of characters but "/" and every other character for
// itself; a file source with a relative path or an empty, "." or ".." segment
// is refused before any pattern is looked at; and an empty list restricts
// nothing. The oracle is a regular expression built from the pattern.
func FuzzCheckSecretSource(f *testing.F) {
	for _, seed := range [][3]string{
		{"env:SANDBOX_*", "", "env:SANDBOX_DB"}, {"env:SANDBOX_*", "", "env:PROD_DB"}, {"file:/etc/sec/*", "env:*", "file:/etc/sec/a"},
		{"file:/etc/sec/*", "", "file:/etc/sec/a/b"}, {"file:/etc/sec/*", "", "file:/etc/sec/../x"}, {"file:/etc/*/db", "", "file:/etc/x/db"},
		{"env:a*b*c", "", "env:abbc"}, {"env:a*b*c", "", "env:ac"}, {"env:*", "", "env:"}, {"env:?", "", "env:?"}, {"env:[a]", "", "env:a"},
		{"env:a.b", "", "env:aXb"}, {"", "", "env:x"}, {"env:x", "", "nocolon"}, {"env:x", "", ":x"}, {"file:/a/b", "", "file:a/b"},
		{"env:**", "", "env:a/b"}, {"env:a\\*", "", "env:a\\x"}, {"file:/a//b", "", "file:/a//b"}, {"file:/a/./b", "", "file:/a/./b"},
		{"env:é*", "", "env:éa"}, {"env:*é", "", "env:aé"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}
	f.Fuzz(func(t *testing.T, first, second, source string) {
		if !utf8.ValidString(first) || !utf8.ValidString(second) || !utf8.ValidString(source) {
			return // the oracle is a regular expression, which reads text
		}
		var patterns []string
		for _, p := range []string{first, second} {
			if p != "" {
				patterns = append(patterns, p)
			}
		}
		err := CheckSecretSource(patterns, source)
		if len(patterns) == 0 {
			must.OKf(t, err, "an empty list refused %q", source)
			return
		}
		scheme, locator, found := strings.Cut(source, ":")
		want := false
		if found {
			refusedBeforeMatching := false
			if scheme == "file" {
				refusedBeforeMatching = !strings.HasPrefix(locator, "/")
				for _, segment := range strings.Split(strings.TrimPrefix(locator, "/"), "/") {
					if segment == "" || segment == "." || segment == ".." {
						refusedBeforeMatching = true
					}
				}
			}
			for _, entry := range patterns {
				entryScheme, pattern, ok := strings.Cut(entry, ":")
				if !ok || entryScheme != scheme || refusedBeforeMatching {
					continue
				}
				expression := "(?s)^" + strings.ReplaceAll(regexp.QuoteMeta(pattern), `\*`, "[^/]*") + "$"
				if regexp.MustCompile(expression).MatchString(locator) {
					want = true
				}
			}
		}
		if (err == nil) != want {
			t.Fatalf("CheckSecretSource(%q, %q) = %v; the pattern rules say permitted=%v", patterns, source, err, want)
		}
		if err != nil {
			if _, ok := err.(*SecretSourceRefusal); !ok || err.Error() == "" {
				t.Fatalf("CheckSecretSource refused as %T %v, not as a SecretSourceRefusal", err, err)
			}
		}
	})
}

// FuzzCheckSecretPath: a file source passes exactly when its locator is an
// absolute path that cleaning leaves unchanged, is not "/" itself — a name
// no reader has to normalize — and is no longer than MaxSecretPathBytes, and
// a source of any other scheme always does.
// A refusal is the *SecretSourceRefusal that names the source.
func FuzzCheckSecretPath(f *testing.F) {
	for _, seed := range []string{
		"file:/etc/sec/a", "file:/var/run/../proc/self/environ", "file:/a/./b", "file:/a//b", "file:/a/b/",
		"file:a/b", "file:", "file:/", "file:/...", "file:/a/..b", "env:../x", "nocolon", "file:/é/ü",
		"file:/" + strings.Repeat("a/", 2047) + "b", "file:/" + strings.Repeat("a/", 2048) + "b",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, source string) {
		err := CheckSecretPath(source)
		scheme, locator, found := strings.Cut(source, ":")
		if !found || scheme != "file" {
			if err != nil {
				t.Fatalf("CheckSecretPath(%q) = %v, want nil for a source that is not a file", source, err)
			}
			return
		}
		plain := strings.HasPrefix(locator, "/") && path.Clean(locator) == locator && locator != "/" &&
			len(locator) <= MaxSecretPathBytes
		if plain != (err == nil) {
			t.Fatalf("CheckSecretPath(%q) = %v, want refused=%v", source, err, !plain)
		}
		var refusal *SecretSourceRefusal
		if err != nil && (!errors.As(err, &refusal) || refusal.Source != source || refusal.Why == "") {
			t.Fatalf("CheckSecretPath(%q) = %#v, want a *SecretSourceRefusal naming the source and why", source, err)
		}
	})
}

// FuzzValidSecretPattern: an entry is accepted exactly when it is at most 256
// bytes, `scheme:pattern` with both halves, a scheme of up to 16 lower-case
// letters and digits that starts with a letter, a UTF-8 pattern with no control
// character, whitespace or comma, and, for a file pattern, an absolute path
// with no empty, "." or ".." segment. A list is at most 32 entries with no
// duplicate, and every refusal says which entry.
func FuzzValidSecretPattern(f *testing.F) {
	for _, seed := range []string{
		"env:SANDBOX_*", "file:/etc/orkstack/secrets/*", "file:/etc/../x", "file:/a/", "file:a", "env:", ":x", "env", "Env:x", "e-nv:x", "1env:x",
		"env:a,b", "env:a b", "env:a\tb", "env:a b", "env:é", "env:\xff", "env:a\x00", strings.Repeat("e", 17) + ":x", strings.Repeat("a", 257),
		"file:/a//b", "file:/./b", "env:a:b", "env:**", "env:[a-z]",
	} {
		f.Add(seed, seed)
	}
	f.Fuzz(func(t *testing.T, entry, other string) {
		scheme, pattern, found := strings.Cut(entry, ":")
		want := len(entry) <= 256 && found && scheme != "" && pattern != "" && len(scheme) <= 16 && utf8.ValidString(pattern)
		for i := 0; want && i < len(scheme); i++ {
			c := scheme[i]
			want = c >= 'a' && c <= 'z' || i > 0 && c >= '0' && c <= '9'
		}
		for _, r := range pattern {
			if want && (r < 0x20 || r == 0x7f || unicode.IsSpace(r) || r == ',') {
				want = false
			}
		}
		if want && scheme == "file" {
			want = strings.HasPrefix(pattern, "/") && !strings.HasSuffix(pattern, "/")
			for _, segment := range strings.Split(strings.TrimPrefix(pattern, "/"), "/") {
				if segment == "" || segment == "." || segment == ".." {
					want = false
				}
			}
		}
		err := ValidSecretPattern(entry)
		if (err == nil) != want {
			t.Fatalf("ValidSecretPattern(%q) = %v; the grammar says accepted=%v", entry, err, want)
		}
		list := []string{entry, other}
		listErr := ValidSecretPatterns(list)
		listWant := want && ValidSecretPattern(other) == nil && entry != other
		if (listErr == nil) != listWant {
			t.Fatalf("ValidSecretPatterns(%q) = %v; accepted=%v", list, listErr, listWant)
		}
		if listErr != nil && !strings.Contains(listErr.Error(), "entry") {
			t.Fatalf("ValidSecretPatterns(%q) refused as %q, which does not say which entry", list, listErr)
		}
	})
}

// FuzzParseBearerChallenge: a registry answers a request with a
// WWW-Authenticate header, which this parser reads to find the token service
// to ask. The header is the registry's, not ours. It reads only a Bearer
// challenge that names a realm, and a challenge written from plain realm,
// service and scope values (a scope with commas inside its quotes, as
// "repository:a:pull,push" is) reads back as those values.
func FuzzParseBearerChallenge(f *testing.F) {
	for _, seed := range []string{
		`Bearer realm="https://auth.example/token",service="registry.example",scope="repository:a/b:pull,push"`,
		`bearer realm=https://auth.example/token`, `Basic realm="x"`, `Bearer service="x"`, `Bearer realm=""`, `Bearer `, `Bearer`, ``,
		`Bearer realm="a",realm="b"`, `Bearer scope="a,b"realm="r"`, `Bearer realm="r\"s"`, `Bearer realm = "r" , service = "s"`,
		"Bearer realm=\"r\"\r\nX: y", `Bearer realm="a=b",service="c=d"`, `BEARER REALM="r"`,
	} {
		f.Add(seed, "https://auth.example/token", "registry.example", "repository:a/b:pull,push")
	}
	f.Fuzz(func(t *testing.T, header, realm, service, scope string) {
		got := parseBearerChallenge(header)
		if got != nil && (got.Realm == "" || !strings.HasPrefix(strings.ToLower(header), "bearer ")) {
			t.Fatalf("parseBearerChallenge(%q) = %+v", header, got)
		}
		for _, value := range []string{realm, service, scope} {
			if strings.ContainsAny(value, "\"\\") || strings.TrimSpace(value) != value {
				return
			}
		}
		if realm == "" {
			return
		}
		written := `Bearer realm="` + realm + `",service="` + service + `",scope="` + scope + `"`
		back := parseBearerChallenge(written)
		if back == nil || back.Realm != realm || back.Service != service || back.Scope != scope {
			t.Fatalf("a challenge written from %q, %q, %q reads back as %+v", realm, service, scope, back)
		}
	})
}

// FuzzParseSourceCatalog: the `sources:` section only re-points a
// first-party name. An accepted table has exactly the first-party names, each
// mapped to a reference the distribution grammar accepts.
func FuzzParseSourceCatalog(f *testing.F) {
	for _, seed := range []string{
		"", "sources: {}\n", "sources:\n  nats: localhost:5001/orkstack/source-nats:dev\n",
		"sources:\n  kafka: ghcr.io/x/y:1\n", "sources:\n  sqs: \"\"\n", "sources: [", "sources:\n  nats: {}\n",
		"sources: {}\n---\nsources: {}\n", "sources:\n  <<: {nats: ghcr.io/x/y:1}\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, document []byte) {
		catalog, err := ParseSourceCatalog(document)
		if err != nil {
			if !strings.Contains(err.Error(), "ORK_SOURCE_CATALOG") || catalog != nil {
				t.Fatalf("ParseSourceCatalog(%q) refused as %q (%v)", document, err, catalog)
			}
			return
		}
		if got, want := catalog.Names(), eventsources.FirstPartyNames(); !slices.Equal(got, want) {
			t.Fatalf("ParseSourceCatalog(%q) names %v, want exactly %v", document, got, want)
		}
		for name, ref := range catalog {
			if _, err := ParseReference(ref); err != nil {
				t.Fatalf("ParseSourceCatalog(%q) maps %s to %q, not a reference: %v", document, name, ref, err)
			}
		}
	})
}

// FuzzParseCatalog: the activity catalog is the operator's table of short
// names to images. An accepted catalog holds only slug names mapped to
// references the distribution grammar accepts, and an empty document is the
// built-in table.
func FuzzParseCatalog(f *testing.F) {
	for _, seed := range []string{
		"", "activities: {}\n", "activities:\n  shell: localhost:5001/orkstack/activity-shell:dev\n", "something: else\n",
		"activities:\n  Shell: ghcr.io/x/y:1\n", "activities:\n  shell: \"\"\n", "activities:\n  shell: notareference\n",
		"activities:\n  shell: --cap-add=ALL.example/x:1\n", "activities:\n  a: ghcr.io/x/y@sha256:" + strings.Repeat("a", 64) + "\n",
		"activities:\n  a: ghcr.io/x/y:1\n  a: ghcr.io/x/z:1\n", "activities: [", "activities:\n  1: ghcr.io/x/y:1\n", "activities:\n  a: {}\n",
		"activities:\n  a: [x]\n", "activities:\n  a: ghcr.io/x/y:1\nextra: 1\n",
		"activities: {}\n---\nactivities: {}\n", "activities: {}\n---\nactivities: [\n", "activities: {}\n---\n\tx: 1\n", "activities: {}\n---\n",
		"---\nactivities: {}\n", "activities: {}\n...\n",
		"activities:\n  shell: !!merge ghcr.io/x/y:1\n", "activities:\n  <<: {shell: ghcr.io/x/y:1}\n", "!!merge activities: {}\n",
	} {
		f.Add([]byte(seed))
	}
	slug := regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	f.Fuzz(func(t *testing.T, document []byte) {
		catalog, err := ParseCatalog(document)
		if line, found := SecondDocumentLine(document); found {
			want := fmt.Sprintf("ORK_ACTIVITY_CATALOG: line %d: a second YAML document begins here", line)
			if err == nil || catalog != nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("ParseCatalog(%q) = %v, %v, want a refusal holding %q", document, catalog, err, want)
			}
			return
		}
		if err != nil {
			if !strings.Contains(err.Error(), "ORK_ACTIVITY_CATALOG") || catalog != nil {
				t.Fatalf("ParseCatalog(%q) refused as %q (%v)", document, err, catalog)
			}
			return
		}
		if strings.TrimSpace(string(document)) == "" && len(catalog) != len(BuiltinActivityCatalog()) {
			t.Fatalf("an empty document is not the built-in table: %v", catalog)
		}
		for name, reference := range catalog {
			if !slug.MatchString(name) || len(name) > 200 {
				t.Fatalf("ParseCatalog(%q) accepted the activity name %q", document, name)
			}
			if _, err := ParseReference(reference); err != nil {
				t.Fatalf("ParseCatalog(%q) accepted %q for %q, which is not a reference: %v", document, reference, name, err)
			}
			if got, err := catalog.ResolveUses("t", name); err != nil || got != reference {
				t.Fatalf("a catalog name %q resolves to %q, %v; the table says %q", name, got, err, reference)
			}
		}
	})
}

// FuzzStrictDecodeError_NamesOnlyAKeyTheDecoderRefused: for any document
// the strict decode refuses, strictDecodeError never panics; when the decoder
// refused no key as undeclared it returns the decoder's own refusal
// unchanged, and otherwise its one sentence names, first, the earliest key
// the decoder refused, at that key's line — at the key's field path, with the
// keys its position takes, sorted, distinct and without the key, or by its
// line alone — and then how many other keys the decoder refused, each
// counted once, naming the first ten of them in line order; outside the
// quoted keys, it never says the decoder's "not found in type" or a Go type.
func FuzzStrictDecodeError_NamesOnlyAKeyTheDecoderRefused(f *testing.F) {
	const orkflow = "apiVersion: orkstack/v1\nkind: Orkflow\nname: typo\n"
	const iface = "apiVersion: orkstack/v1\nkind: ActivityInterface\n"
	for _, seed := range []struct {
		source string
		iface  bool
	}{
		{orkflow + "tasks:\n  - id: a\n    uses: shell\n    need: [a]\n", false},
		{orkflow + "tsks:\n  - id: a\n", false},
		{orkflow + "tsks: 1\n\"a\\nb\": 2\npinz: 3\n", false},
		{orkflow + "\"x not found in type y\": 1\n", false},
		{orkflow + "pins:\n  p: &p {timeout_second: 1}\n  q: *p\n", false},
		{orkflow + "tasks:\n  - id: a\n    with: &w {id: b, bogus: 1}\n    wrong1: 1\n  - <<: *w\n", false},
		{orkflow + "k1: 1\nk2: 1\nk3: 1\nk4: 1\nk5: 1\nk6: 1\nk7: 1\nk8: 1\nk9: 1\nk10: 1\nk11: 1\nk12: 1\n", false},
		{orkflow + "pins:\n  build:\n    timeout_second: 60\n", false},
		{orkflow + "tasks:\n  - id: a\n    retry:\n      max_attempts: 3\n", false},
		{orkflow + "tasks:\n  - id: a\n    secrets:\n      - name: db\n        sorce: env:DB\n", false},
		{orkflow + "tasks:\n  - &k id: a\n  - *k : b\n    timeout_seconds: abc\n", false},
		{orkflow + "tasks:\n  - id: a\n    with: {command: &k bogus}\n  - *k : b\n", false},
		{orkflow + "tasks:\n  - id: a\n    with: &w {id: b, bogus: 1}\n  - <<: *w\n", false},
		{orkflow + "pins:\n  p: &p {timeout_seconds: 1}\n  q:\n    <<: *p\n    x: 1\n", false},
		{orkflow + "tasks:\n  - ? [a]\n    : b\n", false},
		{orkflow + "tasks:\n  - id: a\n    ~: x\n    timeout_seconds: abc\n", false},
		{iface + "field:\n  a:\n    type: string\n", true},
		{iface + "fields:\n  a:\n    type: string\n    pattern: x\n", true},
		{iface + "ops:\n  get:\n    feilds:\n      a:\n        type: string\n", true},
	} {
		f.Add([]byte(seed.source), seed.iface)
	}
	// The key may hold a line break, so the pattern is (?s).
	declared := regexp.MustCompile(`(?s)^field (.*) not found in type \S+$`)
	// A quoted key, which may say anything the author wrote.
	quoted := regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)
	type refused struct {
		line int
		key  string
	}
	f.Fuzz(func(t *testing.T, source []byte, isInterface bool) {
		typ, kind := reflect.TypeOf(document{}), KindOrkflow
		if isInterface {
			typ, kind = reflect.TypeOf(interfaceDocument{}), "activity interface"
		}
		decoder := yaml.NewDecoder(bytes.NewReader(source))
		decoder.KnownFields(true)
		err := decoder.Decode(reflect.New(typ).Interface())
		if err == nil || errors.Is(err, io.EOF) {
			return
		}
		refusal := strictDecodeError(source, typ, kind, err)
		var keys []refused
		var loadErrs *yaml.LoadErrors
		if errors.As(err, &loadErrs) {
			seen := map[refused]bool{}
			for _, entry := range loadErrs.Errors {
				m := declared.FindStringSubmatch(entry.Message)
				if m == nil {
					continue
				}
				if entry.Mark.Line <= 0 {
					t.Fatalf("the decoder refused the key %q at no line", m[1])
				}
				if k := (refused{entry.Mark.Line, m[1]}); !seen[k] {
					seen[k] = true
					keys = append(keys, k)
				}
			}
			sort.SliceStable(keys, func(i, j int) bool { return keys[i].line < keys[j].line })
		}
		if len(keys) == 0 {
			if refusal.Error() != "parse yaml: "+err.Error() {
				t.Fatalf("refusal %q is not the decoder's %q, which refused no key", refusal, err)
			}
			return
		}
		var validation *ValidationError
		if !errors.As(refusal, &validation) {
			t.Fatalf("refusal %q of the refused keys %v is not a ValidationError", refusal, keys)
		}
		message := validation.Error()
		// Outside the author's own quoted keys, which may say anything,
		// nothing of the decoder's, and the structure of the sentence is read.
		unquoted := quoted.ReplaceAllString(message, `""`)
		if strings.Contains(unquoted, "not found in type") || strings.Contains(unquoted, "dsl.") {
			t.Fatalf("refusal %q names the decoder's internals", message)
		}
		first, rest := keys[0], keys[1:]
		// It names, first, the earliest key the decoder refused, at its line.
		if opening := fmt.Sprintf("line %d: unknown key %q", first.line, first.key); !strings.HasPrefix(message, opening) {
			t.Fatalf("refusal %q does not open by naming the earliest refused key, %s", message, opening)
		}
		// Then how many others the decoder refused, and the first ten of them
		// by name and line; no count when there are none.
		counted := regexp.MustCompile(`and (\d+) more unknown key`).FindStringSubmatch(unquoted)
		switch {
		case len(rest) == 0 && counted != nil:
			t.Fatalf("refusal %q counts other unknown keys, but the decoder refused none", message)
		case len(rest) > 0 && (counted == nil || counted[1] != strconv.Itoa(len(rest))):
			t.Fatalf("refusal %q does not count the %d other refused keys %v", message, len(rest), rest)
		}
		for _, k := range rest[:min(len(rest), 10)] {
			if named := fmt.Sprintf("%q at line %d", k.key, k.line); !strings.Contains(message, named) {
				t.Fatalf("refusal %q does not name the other refused key %s", message, named)
			}
		}
		// A key found in the document is placed at its field path and the
		// sentence ends with the keys its position takes; one found only by
		// its line (a merge delivered it) is placed nowhere and takes none.
		// The marker is looked for outside the quoted keys, since a key may
		// say "; allowed: " itself.
		const marker = "; allowed: "
		if !strings.Contains(unquoted, marker) {
			if validation.Field != "" {
				t.Fatalf("refusal %q names no allowed keys, but is placed at %q", message, validation.Field)
			}
			return
		}
		parent, ok := "", validation.Field == first.key
		if !ok {
			parent, ok = strings.CutSuffix(validation.Field, "."+first.key)
		}
		if !ok {
			t.Fatalf("%q is placed at %q, not at the path of %q, the first key the decoder refused (%q)",
				message, validation.Field, first.key, loadErrs)
		}
		// The path is the author's keys, so it is written as it is only when
		// it holds nothing but a path's own characters, and quoted otherwise:
		// a quote or a word in it would read as the sentence's.
		shown := parent
		if strings.Trim(parent, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.[]-") != "" {
			shown = strconv.Quote(parent)
		}
		if !strings.Contains(unquoted, kind) || (parent != "" && !strings.Contains(message, "in "+shown+" of the "+kind)) {
			t.Fatalf("refusal %q does not say where %q stands: %q of the %s", message, first.key, parent, kind)
		}
		// The allowed keys end the sentence: sorted, distinct, and not the
		// key that was refused. (The keys a position takes are declared tags,
		// which never hold the marker, so the last one begins the list.)
		allowed := strings.Split(message[strings.LastIndex(message, marker)+len(marker):], ", ")
		if !sort.StringsAreSorted(allowed) {
			t.Fatalf("the allowed keys %q are not sorted", allowed)
		}
		for i, key := range allowed {
			if key == "" || (i > 0 && key == allowed[i-1]) {
				t.Fatalf("the allowed keys %q repeat or hold an empty key", allowed)
			}
			if key == first.key {
				t.Fatalf("the allowed keys %q offer %q, the key refused as unknown", allowed, first.key)
			}
		}
	})
}

// FuzzSafeBodyReason: the prefix safeBodyReason reads of a registry's error body
// never changes the reason: it is SafeReason of the whole body, trimmed.
func FuzzSafeBodyReason(f *testing.F) {
	for _, seed := range []string{
		"", " not found\n", "a\x1b]0;pwn\x07b", "\u009b31m\u202eevil", "\xff\xfe", strings.Repeat(" ", 600) + "x",
		strings.Repeat("a", 512), strings.Repeat("a", 515) + "日", strings.Repeat("日", 300), strings.Repeat("\xff", 600),
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		if got, want := safeBodyReason(body), SafeReason(strings.TrimSpace(string(body))); got != want {
			t.Fatalf("safeBodyReason(%q) = %q, want %q", body, got, want)
		}
	})
}
