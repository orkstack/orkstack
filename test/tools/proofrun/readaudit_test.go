package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const auditRoot = "/work/repo"

func TestAuditTestlog_KeepsOpensStatsAndChdirsInsideTheRepo(t *testing.T) {
	log := "# test log\n" +
		"getenv HOME\n" +
		"open ../../docs/CLI.md\n" +
		"stat ../../README.md\n" +
		"chdir ../../site/content\n" +
		"open /etc/passwd\n" +
		"open " + auditRoot + "/AGENTS.md\n" +
		"open ../../../outside\n"
	got := auditFromTestlog(strings.NewReader(log), auditRoot+"/cmd/orkctl", auditRoot)
	want := []string{"AGENTS.md", "README.md", "docs/CLI.md", "site/content/"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// A chdir moves the directory later relative paths are read from.
func TestAuditTestlog_ARelativePathFollowsTheLastChdir(t *testing.T) {
	log := "# test log\nchdir " + auditRoot + "/docs\nopen CLI.md\nchdir /tmp/elsewhere\nopen secret.txt\nchdir " + auditRoot + "\nopen go.mod\n"
	got := auditFromTestlog(strings.NewReader(log), auditRoot+"/cmd/x", auditRoot)
	want := []string{"./", "docs/", "docs/CLI.md", "go.mod"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// A path that names a directory on disk is a directory read, whatever call
// opened it.
func TestAuditMarkDirs_AddsTheSlashToDirectories(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "docs", "deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "docs", "a.md"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	got := auditMarkDirs([]string{"docs", "docs/a.md", "docs/deep/", "gone"}, root)
	want := []string{"docs/", "docs/a.md", "docs/deep/", "gone"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestAuditStrace_KeepsOnlySuccessfulFileCallsInsideTheRepo(t *testing.T) {
	tr := strings.Join([]string{
		`1234 openat(AT_FDCWD, "` + auditRoot + `/deploy/compose.yaml", O_RDONLY|O_CLOEXEC) = 3`,
		`1234 openat(AT_FDCWD, "` + auditRoot + `/missing.txt", O_RDONLY) = -1 ENOENT (No such file or directory)`,
		`1235 newfstatat(AT_FDCWD, "` + auditRoot + `/images", {st_mode=S_IFDIR|0755, ...}, 0) = 0`,
		`1235 execve("` + auditRoot + `/bin/ork", ["ork"], 0x7ffd /* 40 vars */) = 0`,
		`1236 openat(AT_FDCWD, "/usr/lib/libc.so.6", O_RDONLY) = 3`,
		`1236 +++ exited with 0 +++`,
		`1236 openat(AT_FDCWD, "` + auditRoot + `/ui/\"odd\".ts", O_RDONLY) = 4`,
	}, "\n")
	got := auditFromStrace(strings.NewReader(tr), auditRoot)
	want := []string{"bin/ork", "deploy/compose.yaml", "images", `ui/"odd".ts`}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestAuditTestlog_AnIncompleteLogIsRefused(t *testing.T) {
	for _, in := range []string{"", "open a\n", "# test log v1\nopen a\n"} {
		if _, err := auditFromTestlogErr(strings.NewReader(in), auditRoot, auditRoot); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}

func TestAuditStrace_ReadsPidPrefixesAndOctalEscapes(t *testing.T) {
	tr := "[pid  4321] openat(AT_FDCWD, \"" + auditRoot + "/a\\33b\", O_RDONLY) = 3\n" +
		"[pid 4321] openat(AT_FDCWD, \"" + auditRoot + "/c.txt\", O_RDONLY <unfinished ...>\n"
	if got := auditFromStrace(strings.NewReader(tr), auditRoot); len(got) != 0 {
		t.Errorf("got %v: an escape byte is not a plain name, and an unfinished call is dropped", got)
	}
	got := auditFromStrace(strings.NewReader("[pid  7] openat(AT_FDCWD, \""+auditRoot+"/d\\101.txt\", O_RDONLY) = 3\n"), auditRoot)
	if !reflect.DeepEqual(got, []string{"dA.txt"}) {
		t.Errorf("got %v", got)
	}
}

func TestAuditRel_TheRootItselfIsADirectoryRead(t *testing.T) {
	got := auditFromTestlog(strings.NewReader("# test log\nopen "+auditRoot+"\nchdir "+auditRoot+"\n"), auditRoot, auditRoot)
	if !reflect.DeepEqual(got, []string{"./"}) {
		t.Errorf("got %v", got)
	}
}

func TestAuditCanary_RefusesTokenShapedOutput(t *testing.T) {
	for _, bad := range []string{"docs/ghs_abcdefghijklmnopqrstuvwxyz0123456789", "a/ghp_abcdefghijklmnopqrstuvwxyz0123456789", "x/github_pat_11AAAAAAAAAAAAAAAAAAAA", "AKIAABCDEFGHIJKLMNOP", "ASIAABCDEFGHIJKLMNOP", "a/gho_abcdefghijklmnopqrstuvwxyz0123", "b/xoxb-1234567890-abcdef", "c/eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0"} {
		if auditCanary([]string{bad}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if err := auditCanary([]string{"docs/CLI.md", "ui/src/a.ts"}); err != nil {
		t.Error(err)
	}
}

func TestAuditStatic_ReadsGoListJSONStreams(t *testing.T) {
	js := `{"Dir":"` + auditRoot + `/internal/webui","GoFiles":["webui.go"],"TestGoFiles":["webui_test.go"],"EmbedFiles":["dist/index.html"]}
{"Dir":"/usr/local/go/src/fmt","GoFiles":["print.go"]}
{"Dir":"` + auditRoot + `/cmd/ork","GoFiles":["main.go"],"XTestGoFiles":["x_test.go"],"SFiles":["asm.s"],"Module":{"Dir":"` + auditRoot + `"}}`
	got, err := auditFromGoList(strings.NewReader(js), auditRoot)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"cmd/ork/asm.s", "cmd/ork/main.go", "cmd/ork/x_test.go", "go.mod", "go.sum", "internal/webui/dist/index.html", "internal/webui/webui.go", "internal/webui/webui_test.go"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	for _, bad := range []string{"{not json", "", `{"Dir":"/x","Error":{"Err":"boom"}}`} {
		if _, err := auditFromGoList(strings.NewReader(bad), auditRoot); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func FuzzAuditStrace(f *testing.F) {
	f.Add(`1 openat(AT_FDCWD, "` + auditRoot + `/a/b", O_RDONLY) = 3`)
	f.Add(`openat(AT_FDCWD, "` + auditRoot + `/../../etc/x", 0) = 3`)
	f.Add("garbage \x00 \"\n")
	f.Fuzz(func(t *testing.T, in string) {
		for _, p := range auditFromStrace(strings.NewReader(in), auditRoot) {
			if p == "" || strings.HasPrefix(p, "/") || hasDotDot(p) || !plainName(p) {
				t.Fatalf("reduced to %q", p)
			}
		}
	})
}

func FuzzAuditTestlog(f *testing.F) {
	f.Add("# test log\nopen ../../docs/CLI.md\nchdir ../x\n")
	f.Add("open /\nopen ../../../../\n")
	f.Fuzz(func(t *testing.T, in string) {
		for _, p := range auditFromTestlog(strings.NewReader(in), auditRoot+"/cmd/x", auditRoot) {
			if p == "" || strings.HasPrefix(p, "/") || hasDotDot(p) || !plainName(p) {
				t.Fatalf("reduced to %q", p)
			}
		}
	})
}

// hasDotDot reports whether a path has a ".." component (a file may be named
// "..x").
func hasDotDot(p string) bool {
	for _, c := range strings.Split(p, "/") {
		if c == ".." {
			return true
		}
	}
	return false
}
