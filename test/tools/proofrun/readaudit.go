package main

// The read audit (E115 step 2): which files of the repository a proof part
// reads. It is a report and never a gate: nothing here is part of a proof,
// `parts_expected` or the merger, and no carrying decision may rest on it
// until a reviewed, committed file says so.
//
// Three sources are united, because none sees everything:
//   - `-test.testlogfile`, the Go test cache's own record of the opens, stats
//     and chdirs the test process makes through package os (the same
//     mechanism `go test` uses to decide a cached result is still valid);
//   - `strace -f -e trace=%file` of the job's own descendants (ork, orker,
//     make, bun), which the test log cannot see;
//   - static inputs: `go list -test -deps -json`, which names the compiled and
//     embedded files that no run-time trace shows.
//
// Weighed and not built: dorny/paths-filter and GitHub `paths:` (they filter
// by path and say nothing of what a test reads), Bazel/Nx/Pants/turborepo (a
// build system to adopt, not a reader of one), bpftrace/opensnoop and fanotify
// (host-wide, need privileges the hosted runner's job does not have; strace
// of the job's own children does not). Not seen by any source, and said so in
// every report: processes the container daemon starts (covered only by whole
// build-context and bind-mount directories), reads through io_uring, and
// reads inside a browser sandbox.

import (
	"bufio"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// auditRel returns p as a path relative to root, with a trailing slash when
// dir is set, or "" when p is outside root or not plain.
func auditRel(p, root string, dir bool) string {
	p = filepath.Clean(p)
	rel, err := filepath.Rel(root, p)
	if rel == "." && err == nil {
		return "./"
	}
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) || !plainName(rel) {
		return ""
	}
	if dir {
		rel += "/"
	}
	return rel
}

func auditSorted(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// testlogHeader is the first line of a Go test log.
const testlogHeader = "# test log"

// auditFromTestlog reads a Go test log (`-test.testlogfile`): "open P",
// "stat P" and "chdir P", P relative to the test's working directory cwd. A
// chdir names a directory and so does a read of one, which the log cannot
// tell from a file: a chdir target is the only entry marked as a directory.
func auditFromTestlog(r io.Reader, cwd, root string) []string {
	out, _ := auditFromTestlogErr(r, cwd, root)
	return out
}

// auditFromTestlogErr is auditFromTestlog with the scanner's error: a line
// over the bound ends the parse, and a report must say so.
func auditFromTestlogErr(r io.Reader, cwd, root string) ([]string, error) {
	set := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	first := true
	for sc.Scan() {
		if first {
			first = false
			if sc.Text() != testlogHeader {
				// A log a crash, a panic or a timeout cut short has no header
				// (it is written only when the test log is flushed).
				return nil, fmt.Errorf("not a complete test log: it does not start with %q", testlogHeader)
			}
			continue
		}
		op, p, ok := strings.Cut(sc.Text(), " ")
		if !ok || (op != "open" && op != "stat" && op != "chdir") {
			continue
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(cwd, p)
		}
		if op == "chdir" {
			// Later relative paths are read from the new directory, as go
			// test itself reads this log (cmd/go/internal/test).
			cwd = p
		}
		if rel := auditRel(p, root, op == "chdir"); rel != "" {
			set[rel] = true
		}
	}
	if first && sc.Err() == nil {
		return nil, fmt.Errorf("not a complete test log: it is empty")
	}
	return auditSorted(set), sc.Err()
}

// auditMarkDirs adds the trailing slash to every path that is a directory
// under root: the test log writes a directory read as a plain open.
func auditMarkDirs(paths []string, root string) []string {
	set := map[string]bool{}
	for _, p := range paths {
		if !strings.HasSuffix(p, "/") {
			if fi, err := os.Stat(filepath.Join(root, p)); err == nil && fi.IsDir() {
				p += "/"
			}
		}
		set[p] = true
	}
	return auditSorted(set)
}

// straceCall matches a successful file system call of `strace -f`: its first
// quoted argument, and a result that is not an error.
var straceCall = regexp.MustCompile(`^(?:\[pid\s+\d+\]\s+|\d+\s+)?(openat|open|stat|lstat|newfstatat|statx|access|faccessat2?|readlink|readlinkat|execve)\((?:AT_FDCWD, |\d+, )?"((?:[^"\\]|\\.)*)"`)

// straceUnquote undoes strace's string escapes: \n \t \" \\ and one to three
// octal digits (strace writes \33, not \033), or \x and two hex digits.
func straceUnquote(q string) (string, bool) {
	var b []byte
	for i := 0; i < len(q); i++ {
		c := q[i]
		if c != '\\' {
			b = append(b, c)
			continue
		}
		i++
		if i >= len(q) {
			return "", false
		}
		switch e := q[i]; {
		case e == 'n':
			b = append(b, '\n')
		case e == 't':
			b = append(b, '\t')
		case e == '"' || e == '\\':
			b = append(b, e)
		case e >= '0' && e <= '7':
			v, n := int(e-'0'), 1
			for n < 3 && i+1 < len(q) && q[i+1] >= '0' && q[i+1] <= '7' {
				i++
				v = v*8 + int(q[i]-'0')
				n++
			}
			if v > 255 {
				return "", false
			}
			b = append(b, byte(v))
		case e == 'x' && i+2 < len(q):
			v, err := strconv.ParseUint(q[i+1:i+3], 16, 8)
			if err != nil {
				return "", false
			}
			b = append(b, byte(v))
			i += 2
		default:
			return "", false
		}
	}
	return string(b), true
}

// auditFromStrace reads `strace -f -e trace=%file` output. Calls that failed
// (`= -1 ...`) read nothing and are dropped; so are paths outside root. A
// A call split by another thread (<unfinished ...>) is not stitched and is dropped: a hole the report names.
func auditFromStrace(r io.Reader, root string) []string {
	set := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for sc.Scan() {
		line := sc.Text()
		m := straceCall.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		i := strings.LastIndex(line, ") = ")
		if i < 0 || strings.HasPrefix(line[i+4:], "-1") {
			continue
		}
		p, ok := straceUnquote(m[2])
		if !ok || !filepath.IsAbs(p) {
			continue
		}
		if rel := auditRel(p, root, false); rel != "" {
			set[rel] = true
		}
	}
	return auditSorted(set)
}

// auditFromGoList reads the stream of `go list -test -deps -json`: every
// source, test, embedded and other file of every package inside root.
func auditFromGoList(r io.Reader, root string) ([]string, error) {
	type pkg struct {
		Dir                                                                                                                                                      string
		GoFiles, CgoFiles, TestGoFiles, XTestGoFiles, EmbedFiles, TestEmbedFiles, XTestEmbedFiles, OtherFiles, SFiles, CFiles, HFiles, SysoFiles, IgnoredGoFiles []string
		Module                                                                                                                                                   *struct{ Dir string }
		Error                                                                                                                                                    *struct{ Err string }
	}
	set := map[string]bool{}
	dec := jsontext.NewDecoder(r)
	n := 0
	for {
		var p pkg
		if err := json.UnmarshalDecode(dec, &p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("go list output: %w", err)
		}
		n++
		if p.Error != nil {
			return nil, fmt.Errorf("go list: package in %s: %s", p.Dir, p.Error.Err)
		}
		if p.Module != nil {
			for _, f := range []string{"go.mod", "go.sum"} {
				if rel := auditRel(filepath.Join(p.Module.Dir, f), root, false); rel != "" {
					set[rel] = true
				}
			}
		}
		for _, files := range [][]string{p.GoFiles, p.CgoFiles, p.TestGoFiles, p.XTestGoFiles, p.EmbedFiles, p.TestEmbedFiles, p.XTestEmbedFiles, p.OtherFiles, p.SFiles, p.CFiles, p.HFiles, p.SysoFiles, p.IgnoredGoFiles} {
			for _, f := range files {
				if rel := auditRel(filepath.Join(p.Dir, f), root, false); rel != "" {
					set[rel] = true
				}
			}
		}
	}
	if n == 0 {
		return nil, errors.New("go list output holds no package")
	}
	return auditSorted(set), nil
}

// auditUnion merges path sets.
func auditUnion(sets ...[]string) []string {
	set := map[string]bool{}
	for _, s := range sets {
		for _, p := range s {
			set[p] = true
		}
	}
	return auditSorted(set)
}

var auditSecret = regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{10,}|(AKIA|ASIA)[0-9A-Z]{16}|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}|xox[abpr]-[A-Za-z0-9-]{10,}`)

// auditCanary refuses a report that holds something shaped like a token: the
// report is an artifact of a public repository.
func auditCanary(paths []string) error {
	for _, p := range paths {
		if auditSecret.MatchString(p) {
			return fmt.Errorf("a path looks like a credential; the report is not written")
		}
	}
	return nil
}

// auditHoles is what no source sees, written at the top of every report so a
// path missing from it is never read as "not read".
var auditHoles = []string{
	"processes the container daemon starts (covered only by the whole build contexts and bind-mount directories named with -dir)",
	"reads made through io_uring",
	"reads inside a browser's sandbox",
	"relative paths in a strace log (only absolute paths are attributed)",
	"files read by processes a test starts (git, go, bun, ork, orker): the test log records only the executable's path, and strace is not run",
	"raw syscall and cgo reads",
	"the integration lane (the report audits the unit lane and the static inputs only)",
	"a file a test opened and found missing is listed as read (the log names a file before it knows it exists)",
}

func cmdReadAudit(args []string) int {
	fs := flag.NewFlagSet("read-audit", flag.ContinueOnError)
	root := fs.String("root", ".", "the repository root; only paths inside it are reported")
	out := fs.String("out", "", "where to write the report (stdout when empty)")
	golist := fs.String("golist", "", "a file holding `go list -test -deps -json` output")
	var testlogs, stracelogs, dirs, notes multiFlag
	fs.Var(&testlogs, "testlog", "DIR=FILE: a -test.testlogfile written by a test run in DIR (repeatable)")
	fs.Var(&stracelogs, "strace", "a `strace -f -e trace=%file` log (repeatable)")
	fs.Var(&dirs, "dir", "a repository directory read whole by a process no tracer sees: a docker build context or a bind-mount source (repeatable)")
	fs.Var(&notes, "note", "a line for the report header, such as the packages that could not be audited (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	abs, err := filepath.Abs(*root)
	if err == nil {
		abs, err = filepath.EvalSymlinks(abs)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
		return 2
	}
	var sets [][]string
	for _, tl := range testlogs {
		i := strings.LastIndex(tl, "=")
		dir, file, ok := "", "", i >= 0
		if ok {
			dir, file = tl[:i], tl[i+1:]
		}
		if !ok {
			fmt.Fprintf(os.Stderr, "proofrun read-audit: -testlog %q: want DIR=FILE\n", tl)
			return 2
		}
		f, err := os.Open(file)
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
			return 2
		}
		d, err := filepath.Abs(dir)
		if err == nil {
			d, err = filepath.EvalSymlinks(d)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
			return 2
		}
		read, err := auditFromTestlogErr(f, d, abs)
		_ = f.Close()
		if err != nil {
			fmt.Fprintf(os.Stderr, "proofrun read-audit: %s: %v\n", file, err)
			return 2
		}
		sets = append(sets, auditMarkDirs(read, abs))
	}
	for _, file := range stracelogs {
		f, err := os.Open(file)
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
			return 2
		}
		sets = append(sets, auditFromStrace(f, abs))
		_ = f.Close()
	}
	if *golist != "" {
		f, err := os.Open(*golist)
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
			return 2
		}
		static, err := auditFromGoList(f, abs)
		_ = f.Close()
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
			return 2
		}
		sets = append(sets, static)
	}
	for _, d := range dirs {
		rel := auditRel(filepath.Join(abs, d), abs, true)
		if rel == "" {
			fmt.Fprintf(os.Stderr, "proofrun read-audit: -dir %q is not a directory inside the repository\n", d)
			return 2
		}
		sets = append(sets, []string{rel})
	}
	paths := auditUnion(sets...)
	if err := auditCanary(paths); err != nil {
		fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
		return 1
	}
	var b strings.Builder
	b.WriteString("# read audit: a report, never a gate. A path below is read; a path missing is NOT shown to be unread.\n")
	for _, h := range auditHoles {
		b.WriteString("# not seen by any source: " + h + "\n")
	}
	for _, n := range notes {
		b.WriteString("# " + strings.ReplaceAll(n, "\n", " ") + "\n")
	}
	for _, p := range paths {
		b.WriteString(p + "\n")
	}
	if *out == "" {
		fmt.Print(b.String())
		return 0
	}
	if err := os.WriteFile(*out, []byte(b.String()), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "proofrun read-audit:", err)
		return 2
	}
	return 0
}
