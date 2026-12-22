package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/orkstack/orkstack/internal/dist"
)

// protoCheckOptions are one proto-check run. The CLI fills basesFile only;
// tests may point root, files and bufPath elsewhere.
type protoCheckOptions struct {
	Root           string // repository root (default ".")
	BasesFile      string
	RemovalsFile   string // default <Root>/scripts/proto-removals.txt
	Changelog      string // default <Root>/CHANGELOG.md
	BufPath        string // empty: build tools/buf through scripts/tools-buf.sh
	ToolsBufScript string // default repoScriptPath("tools-buf.sh")
	OrkerRPCs      string // default <Root>/scripts/orker-rpcs.txt
	EngineServed   string // default <Root>/scripts/engine-served-rpcs.txt
	Transport      string // default repoScriptPath("transport-errors.txt")
}

type bufConfigYAML struct {
	Modules []struct {
		Path     string   `yaml:"path"`
		Excludes []string `yaml:"excludes"`
	} `yaml:"modules"`
}

type protoModuleConfig struct {
	Paths    []string
	Excludes []string
}

func parseBufModuleConfig(b []byte) (protoModuleConfig, error) {
	var cfg bufConfigYAML
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return protoModuleConfig{}, err
	}
	if len(cfg.Modules) == 0 {
		return protoModuleConfig{}, fmt.Errorf("buf.yaml declares no modules")
	}
	var out protoModuleConfig
	for _, m := range cfg.Modules {
		p := strings.TrimSuffix(strings.TrimSpace(m.Path), "/")
		if p == "" {
			return protoModuleConfig{}, fmt.Errorf("buf.yaml has a module with no path")
		}
		out.Paths = append(out.Paths, p)
		for _, e := range m.Excludes {
			e = strings.TrimSuffix(strings.TrimSpace(e), "/")
			if e != "" {
				out.Excludes = append(out.Excludes, e)
			}
		}
	}
	return out, nil
}

func pathUnder(p, dir string) bool {
	dir = strings.TrimSuffix(dir, "/")
	if dir == "" || dir == "." {
		return true
	}
	return p == dir || strings.HasPrefix(p, dir+"/")
}

func (cfg protoModuleConfig) covers(p string) bool {
	in := false
	for _, d := range cfg.Paths {
		if pathUnder(p, d) {
			in = true
			break
		}
	}
	if !in {
		return false
	}
	for _, e := range cfg.Excludes {
		if pathUnder(p, e) {
			return false
		}
	}
	return true
}

func protoGitFileAt(root, commit, path string) ([]byte, bool, error) {
	out, code, stderr, err := localGit(root, "ls-tree", "-z", commit, "--", path)
	if err != nil {
		return nil, false, err
	}
	if code != 0 {
		return nil, false, fmt.Errorf("git ls-tree %s %s: exit %d: %s", short(commit), path, code, strings.TrimSpace(stderr))
	}
	if out == "" {
		return nil, false, nil
	}
	var blob string
	for _, entry := range strings.Split(out, "\x00") {
		if entry == "" {
			continue
		}
		meta, name, ok := strings.Cut(entry, "\t")
		if !ok || name != path {
			continue
		}
		f := strings.Fields(meta)
		if len(f) != 3 || f[1] != "blob" {
			return nil, false, fmt.Errorf("%s at %s is not a blob", path, short(commit))
		}
		blob = f[2]
	}
	if blob == "" {
		return nil, false, nil
	}
	content, code, stderr, err := localGit(root, "cat-file", "blob", blob)
	if err != nil {
		return nil, false, err
	}
	if code != 0 {
		return nil, false, fmt.Errorf("git cat-file blob %s (%s at %s): exit %d: %s", blob, path, short(commit), code, strings.TrimSpace(stderr))
	}
	return []byte(content), true, nil
}

func extractTarFile(tarPath, dest string) error {
	f, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.FromSlash(hdr.Name)
		clean := filepath.Clean(name)
		if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
			return fmt.Errorf("archive entry %q escapes the base directory", hdr.Name)
		}
		target := filepath.Join(dest, clean)
		switch hdr.Typeflag {
		case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			// Metadata headers git archive writes; not files of the base.
			continue
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			w, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			if _, err := io.Copy(w, tr); err != nil {
				w.Close()
				return err
			}
			if err := w.Close(); err != nil {
				return err
			}
		default:
			// Symlinks and special entries are not part of proto bases.
			return fmt.Errorf("archive entry %q has unsupported type %v", hdr.Name, hdr.Typeflag)
		}
	}
}

func bufCommandEnv(work string) []string {
	m := envMap(os.Environ())
	m["BUF_CACHE_DIR"] = filepath.Join(work, "bufcache")
	m["GOFLAGS"] = "-mod=readonly"
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	return out
}

type bufRun struct {
	code   int
	output string
	err    error
}

func runBufCommand(bufPath, dir, work string, args ...string) bufRun {
	cmd := exec.Command(bufPath, args...)
	cmd.Dir = dir
	cmd.Env = bufCommandEnv(work)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		if ok := asExitError(err, &exit); ok {
			code = exit.ExitCode()
		} else {
			return bufRun{code: -1, output: out.String(), err: err}
		}
	}
	return bufRun{code: code, output: out.String()}
}

func asExitError(err error, target **exec.ExitError) bool {
	return errors.As(err, target)
}

// bufImageNonImportCount counts the descriptors buf built from the module's
// own files (each one exists under a module path in the extracted base), not
// imported files. buf names a descriptor relative to its module root.
// filterOwnProtoFiles keeps only descriptors whose source file exists under a
// module path in dir, leaving out imported files (google/protobuf and the
// like) that are not proto elements of this repository.
func filterOwnProtoFiles(img *protoImage, cfg protoModuleConfig, dir string) (*protoImage, error) {
	var files []*descriptorpb.FileDescriptorProto
	for _, f := range img.Files {
		name := f.GetName()
		for _, p := range cfg.Paths {
			rel := name
			if p != "" && p != "." {
				rel = p + "/" + name
			}
			if st, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); err == nil && !st.IsDir() {
				files = append(files, f)
				break
			}
		}
	}
	return buildProtoImageFromFiles(files)
}

func bufImageNonImportCount(img *protoImage, cfg protoModuleConfig, baseDir string) int {
	n := 0
	for _, f := range img.Files {
		name := f.GetName()
		for _, p := range cfg.Paths {
			rel := name
			if p != "" && p != "." {
				rel = p + "/" + name
			}
			if st, err := os.Stat(filepath.Join(baseDir, filepath.FromSlash(rel))); err == nil && !st.IsDir() {
				n++
				break
			}
		}
	}
	return n
}

func gitLSProtoCount(root, commit string, cfg protoModuleConfig) (int, error) {
	out, code, stderr, err := localGit(root, "ls-tree", "-r", "--name-only", commit)
	if err != nil {
		return 0, err
	}
	if code != 0 {
		return 0, fmt.Errorf("git ls-tree -r --name-only %s: exit %d: %s", short(commit), code, strings.TrimSpace(stderr))
	}
	n := 0
	for _, p := range strings.Split(out, "\n") {
		p = strings.TrimSpace(p)
		if p == "" || !strings.HasSuffix(p, ".proto") {
			continue
		}
		if cfg.covers(p) {
			n++
		}
	}
	return n, nil
}

func removalKey(kind, full string) string { return kind + " " + full }

type removalSet struct {
	byKey  map[string]protoRemoval
	all    []protoRemoval
	byKind map[string]map[string]protoRemoval
}

func newRemovalSet(rs []protoRemoval) *removalSet {
	set := &removalSet{byKey: map[string]protoRemoval{}, all: rs, byKind: map[string]map[string]protoRemoval{}}
	for _, r := range rs {
		set.byKey[removalKey(r.Kind, r.FullName)] = r
		if set.byKind[r.Kind] == nil {
			set.byKind[r.Kind] = map[string]protoRemoval{}
		}
		set.byKind[r.Kind][r.FullName] = r
	}
	return set
}

func (s *removalSet) has(kind, full string) bool {
	_, ok := s.byKey[removalKey(kind, full)]
	return ok
}

// coveredByRemoval applies the design's subsumption rules against one base
// image: service covers its RPCs; RPC covers request/response messages no
// other RPC uses; message covers fields and nested types; enum covers values.
func coveredByRemoval(img *protoImage, s *removalSet, kind, full string, memo map[string]bool) bool {
	key := removalKey(kind, full)
	if v, ok := memo[key]; ok {
		return v
	}
	// Mark false first to guard against any unexpected cycle.
	memo[key] = false
	res := false
	if s.has(kind, full) {
		res = true
	} else {
		switch kind {
		case "rpc":
			if m := img.Methods[full]; m != nil && m.Service != "" {
				res = coveredByRemoval(img, s, "service", m.Service, memo)
			}
		case "message":
			if m := img.Messages[full]; m != nil {
				if m.Parent != "" && coveredByRemoval(img, s, "message", m.Parent, memo) {
					res = true
				}
			}
			if !res {
				if users := img.Usage[full]; len(users) == 1 {
					for method := range users {
						if coveredByRemoval(img, s, "rpc", method, memo) {
							res = true
						}
					}
				}
			}
		case "enum":
			if e := img.Enums[full]; e != nil && e.Parent != "" {
				res = coveredByRemoval(img, s, "message", e.Parent, memo)
			}
		case "field":
			parent := parentFullName(full)
			if parent != "" && coveredByRemoval(img, s, "message", parent, memo) {
				res = true
			}
		case "enum_value":
			parent := parentFullName(full)
			if parent != "" && coveredByRemoval(img, s, "enum", parent, memo) {
				res = true
			}
		}
	}
	memo[key] = res
	return res
}

func parentFullName(full string) string {
	if i := strings.LastIndexByte(full, '.'); i >= 0 {
		return full[:i]
	}
	return ""
}

func topFullName(full string) string { return full[strings.LastIndexByte(full, '.')+1:] }

// treeKindsByFullName maps each full name the tree declares to the kinds it
// uses it as.
func treeKindsByFullName(img *protoImage) map[string][]string {
	out := map[string][]string{}
	for _, e := range img.Elements {
		out[e.FullName] = append(out[e.FullName], e.Kind)
	}
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}

func cmdProtoCheck(args []string) int {
	fs := flag.NewFlagSet("proto-check", flag.ContinueOnError)
	bases := fs.String("bases", "", "the base set file proto-bases wrote")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *bases == "" {
		fmt.Fprintln(os.Stderr, "proofrun proto-check -bases <file>")
		return 2
	}
	return runProtoCheck(protoCheckOptions{BasesFile: *bases})
}

func runProtoCheck(o protoCheckOptions) int {
	if o.Root == "" {
		o.Root = "."
	}
	if o.RemovalsFile == "" {
		o.RemovalsFile = filepath.Join(o.Root, "scripts", "proto-removals.txt")
	}
	if o.Changelog == "" {
		o.Changelog = filepath.Join(o.Root, "CHANGELOG.md")
	}
	if o.OrkerRPCs == "" {
		o.OrkerRPCs = filepath.Join(o.Root, "scripts", "orker-rpcs.txt")
	}
	if o.EngineServed == "" {
		o.EngineServed = filepath.Join(o.Root, "scripts", "engine-served-rpcs.txt")
	}
	if o.Transport == "" {
		o.Transport = filepath.Join(o.Root, "scripts", "transport-errors.txt")
	}
	bases, err := readProtoBasesFile(o.BasesFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: %v\n", err)
		return 3
	}
	canonical, err := canonicalProtoBasesJSON(bases)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: canonical bases: %v\n", err)
		return 3
	}
	sum := sha256.Sum256(canonical)
	sha := hex.EncodeToString(sum[:])
	if out := os.Getenv("PROOF_PROTO_SHA256_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(sha+"\n"), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "proto-check: write %s: %v\n", out, err)
			return 3
		}
	}
	removals, err := readProtoRemovalsFile(o.RemovalsFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: removals list: %v\n", err)
		return 3
	}
	changelogBytes, err := os.ReadFile(o.Changelog)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: changelog: %v\n", err)
		return 3
	}
	changelog := string(changelogBytes)
	remSet := newRemovalSet(removals)

	work, err := os.MkdirTemp("", "proofrun-proto-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: temp dir: %v\n", err)
		return 3
	}
	defer os.RemoveAll(work)
	bufPath := o.BufPath
	if bufPath == "" {
		bufPath = filepath.Join(work, "buf")
		script := o.ToolsBufScript
		if script == "" {
			script = repoScriptPath("tools-buf.sh")
		}
		cmd := exec.Command(script, "build", bufPath)
		cmd.Dir = o.Root
		out, err := cmd.CombinedOutput()
		if err != nil {
			fmt.Fprintf(os.Stderr, "proto-check: tools/buf build failed: %v\n%s", err, out)
			return 1
		}
	}

	// buf build on the tree first: a tree that does not compile is
	// infrastructure (3), never a finding.
	treeImagePath := filepath.Join(work, "tree.binpb")
	r := runBufCommand(bufPath, o.Root, work, "build", "-o", treeImagePath)
	if r.err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree: buf did not run: %v\n", r.err)
		return 3
	}
	if r.code != 0 {
		fmt.Fprintf(os.Stderr, "proto-check: tree: buf did not run (exit %d):\n%s", r.code, r.output)
		return 3
	}
	treeBytes, err := os.ReadFile(treeImagePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree image: %v\n", err)
		return 3
	}
	treeImageFull, err := decodeProtoImage(treeBytes)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree image: %v\n", err)
		return 3
	}
	treeManifestBytes, err := os.ReadFile(filepath.Join(o.Root, "buf.yaml"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree buf.yaml: %v\n", err)
		return 3
	}
	treeCfg, err := parseBufModuleConfig(treeManifestBytes)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree buf.yaml: %v\n", err)
		return 3
	}
	treeImage, err := filterOwnProtoFiles(treeImageFull, treeCfg, o.Root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: tree image: %v\n", err)
		return 3
	}

	// Tree's own orker/engine lists.
	treeOrker, err := parseProcedureListFile(o.OrkerRPCs, "scripts/orker-rpcs.txt")
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: %v\n", err)
		return 3
	}
	treeServed, err := parseProcedureListFile(o.EngineServed, "scripts/engine-served-rpcs.txt")
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-check: %v\n", err)
		return 3
	}

	var findings []string
	var infra []string
	treeKinds := treeKindsByFullName(treeImage)
	baseUnion := map[string]bool{}

	for _, b := range bases.Bases {
		tag := b.Tag
		if !releaseTagNameRE.MatchString(tag) {
			infra = append(infra, fmt.Sprintf("%s: tag is not vMAJOR.MINOR.PATCH", tag))
			continue
		}
		if _, err := dist.ParseVersion(tag); err != nil {
			infra = append(infra, fmt.Sprintf("%s: %v", tag, err))
			continue
		}
		// Re-check its commit and its tag before git archive: the recorded
		// commit must be local and the local tag must peel to it.
		_, code, stderr, err := localGit(o.Root, "cat-file", "-e", b.Commit+"^{commit}")
		if err != nil || code != 0 {
			infra = append(infra, fmt.Sprintf("%s: commit %q is not readable: %v %s", tag, b.Commit, err, strings.TrimSpace(stderr)))
			continue
		}
		tagOut, tagCode, tagStderr, tagErr := localGit(o.Root, "rev-parse", "--verify", "--quiet", "refs/tags/"+tag+"^{commit}")
		if tagErr != nil || tagCode != 0 {
			infra = append(infra, fmt.Sprintf("%s: local tag refs/tags/%s names no commit: %v %s", tag, tag, tagErr, strings.TrimSpace(tagStderr)))
			continue
		}
		if local := strings.TrimSpace(tagOut); local != b.Commit {
			infra = append(infra, fmt.Sprintf("%s: local tag refs/tags/%s peels to %s, not the recorded commit %s", tag, tag, local, b.Commit))
			continue
		}
		manifestBytes, _, err := protoGitFileAt(o.Root, b.Commit, "buf.yaml")
		if err != nil || manifestBytes == nil {
			if err == nil {
				err = fmt.Errorf("buf.yaml is absent")
			}
			infra = append(infra, fmt.Sprintf("%s: %v", tag, err))
			continue
		}
		cfg, err := parseBufModuleConfig(manifestBytes)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: buf.yaml: %v", tag, err))
			continue
		}
		// Archive the base into a file and check git archive's status.
		tarPath := filepath.Join(work, tag+".tar")
		baseDir := filepath.Join(work, "base-"+tag)
		if err := os.MkdirAll(baseDir, 0o755); err != nil {
			infra = append(infra, fmt.Sprintf("%s: %v", tag, err))
			continue
		}
		archiveArgs := []string{"archive", "--format=tar", "-o", tarPath, b.Commit, "--", "buf.yaml"}
		archiveArgs = append(archiveArgs, cfg.Paths...)
		_, acode, astderr, aerr := localGit(o.Root, archiveArgs...)
		if aerr != nil || acode != 0 {
			infra = append(infra, fmt.Sprintf("%s: git archive failed: %v %s", tag, aerr, strings.TrimSpace(astderr)))
			continue
		}
		if err := extractTarFile(tarPath, baseDir); err != nil {
			infra = append(infra, fmt.Sprintf("%s: extract archive: %v", tag, err))
			continue
		}
		baseImagePath := filepath.Join(work, "base-"+tag+".binpb")
		br := runBufCommand(bufPath, baseDir, work, "build", "-o", baseImagePath)
		if br.err != nil || br.code != 0 {
			infra = append(infra, fmt.Sprintf("%s: buf did not run (exit %d): %s", tag, br.code, strings.TrimSpace(br.output)))
			continue
		}
		baseBytes, err := os.ReadFile(baseImagePath)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: base image: %v", tag, err))
			continue
		}
		baseImageFull, err := decodeProtoImage(baseBytes)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: base image: %v", tag, err))
			continue
		}
		baseImage, err := filterOwnProtoFiles(baseImageFull, cfg, baseDir)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: base image: %v", tag, err))
			continue
		}
		lsCount, err := gitLSProtoCount(o.Root, b.Commit, cfg)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: %v", tag, err))
			continue
		}
		imgCount := bufImageNonImportCount(baseImageFull, cfg, baseDir)
		if lsCount != imgCount {
			infra = append(infra, fmt.Sprintf("%s: buf's image holds %d non-import files, git ls-tree lists %d .proto files under the base's module paths", tag, imgCount, lsCount))
			continue
		}
		// buf breaking for this base. Every base runs; only 100 is a finding.
		breaking := runBufCommand(bufPath, o.Root, work, "breaking", "--against", baseDir)
		if breaking.err != nil {
			infra = append(infra, fmt.Sprintf("%s: buf breaking did not run: %v", tag, breaking.err))
			continue
		}
		switch breaking.code {
		case 0:
		case 100:
			msg := strings.TrimSpace(breaking.output)
			if msg == "" {
				msg = "buf breaking reported a breaking change"
			}
			findings = append(findings, fmt.Sprintf("proto-check: %s: %s", tag, msg))
		default:
			infra = append(infra, fmt.Sprintf("%s: buf breaking failed (exit %d): %s", tag, breaking.code, strings.TrimSpace(breaking.output)))
			continue
		}
		baseVer, err := dist.ParseVersion(tag)
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: %v", tag, err))
			continue
		}
		// Base element bookkeeping for absent-every-base reporting.
		for key := range baseImage.Elements {
			baseUnion[key] = true
		}
		findings = append(findings, removalCheckForBase(o, tag, baseVer, baseImage, treeImage, treeKinds, remSet, changelog)...)

		// Orker-called procedures and deprecation across bases.
		baseOrkerBytes, present, err := protoGitFileAt(o.Root, b.Commit, "scripts/orker-rpcs.txt")
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: scripts/orker-rpcs.txt: %v", tag, err))
			continue
		}
		var baseOrker []string
		if !present {
			fmt.Printf("proto-check: Orker calls not checked against %s: it predates scripts/orker-rpcs.txt\n", tag)
		} else {
			baseOrker, err = parseProcedureList(baseOrkerBytes, "scripts/orker-rpcs.txt")
			if err != nil {
				infra = append(infra, fmt.Sprintf("%s: scripts/orker-rpcs.txt: %v", tag, err))
				continue
			}
		}
		baseServedBytes, servedPresent, err := protoGitFileAt(o.Root, b.Commit, "scripts/engine-served-rpcs.txt")
		if err != nil {
			infra = append(infra, fmt.Sprintf("%s: scripts/engine-served-rpcs.txt: %v", tag, err))
			continue
		}
		var baseServed []string
		if !servedPresent {
			fmt.Printf("proto-check: engine-served list not checked against %s: it predates scripts/engine-served-rpcs.txt\n", tag)
			for full, m := range baseImage.Methods {
				baseServed = append(baseServed, m.Procedure)
				_ = full
			}
			sort.Strings(baseServed)
		} else {
			baseServed, err = parseProcedureList(baseServedBytes, "scripts/engine-served-rpcs.txt")
			if err != nil {
				infra = append(infra, fmt.Sprintf("%s: scripts/engine-served-rpcs.txt: %v", tag, err))
				continue
			}
		}
		findings = append(findings, orkerChecksForBase(tag, baseImage, treeImage, treeOrker, baseOrker, baseServed, treeServed, present)...)
	}
	// Removal lines whose element is absent from every base no longer needed.
	for _, r := range removals {
		if !baseUnion[removalKey(r.Kind, r.FullName)] {
			fmt.Printf("proto-check: remove %s %s (line %d) is no longer needed: absent from every base\n", r.Kind, r.FullName, r.Line)
		}
	}
	if len(infra) > 0 {
		for _, m := range infra {
			fmt.Fprintln(os.Stderr, "proto-check:", m)
		}
		return 3
	}
	if len(findings) > 0 {
		for _, f := range findings {
			fmt.Println(f)
		}
		return 1
	}
	fmt.Printf("proto-check: %d bases checked (%s); proto removals and changelog entries hold\n", len(bases.Bases), sha[:12])
	return 0
}

func removalCheckForBase(o protoCheckOptions, tag string, baseVer dist.Version, base, tree *protoImage, treeKinds map[string][]string, rem *removalSet, changelog string) []string {
	var out []string
	memo := map[string]bool{}
	// Elements present in base and absent in tree must be covered.
	var removed []protoElement
	for key, be := range base.Elements {
		if _, ok := tree.Elements[key]; ok {
			continue
		}
		removed = append(removed, be)
		if !coveredByRemoval(base, rem, be.Kind, be.FullName, memo) {
			out = append(out, fmt.Sprintf("proto-check: %s: %s %s is absent from the tree and not covered by scripts/proto-removals.txt", tag, be.Kind, be.FullName))
		}
	}
	sort.Slice(removed, func(i, j int) bool {
		if removed[i].Kind != removed[j].Kind {
			return removed[i].Kind < removed[j].Kind
		}
		return removed[i].FullName < removed[j].FullName
	})
	for _, be := range removed {
		switch be.Kind {
		case "field":
			bf := base.Messages[parentFullName(be.FullName)]
			var info protoFieldInfo
			found := false
			if bf != nil {
				info, found = bf.Fields[topFullName(be.FullName)]
			}
			if !found {
				continue
			}
			parent := parentFullName(be.FullName)
			tm := tree.Messages[parent]
			if tm == nil {
				continue // the whole message is gone; its name is checked below
			}
			if !inInt32Ranges(tm.ReservedRanges, info.Number) {
				out = append(out, fmt.Sprintf("proto-check: %s: field %s is removed but its number %d is not reserved in %s in the tree", tag, be.FullName, info.Number, parent))
			}
			if !tm.ReservedNames[info.Name] {
				out = append(out, fmt.Sprintf("proto-check: %s: field %s is removed but its proto name %q is not reserved in %s in the tree", tag, be.FullName, info.Name, parent))
			}
			if !tm.ReservedNames[info.JSONName] {
				out = append(out, fmt.Sprintf("proto-check: %s: field %s is removed but its JSON name %q is not reserved in %s in the tree", tag, be.FullName, info.JSONName, parent))
			}
		case "enum_value":
			parent := parentFullName(be.FullName)
			beIdx := base.Enums[parent]
			te := tree.Enums[parent]
			if beIdx == nil || te == nil {
				continue
			}
			name := topFullName(be.FullName)
			num, ok := beIdx.Values[name]
			if !ok {
				continue
			}
			if !inInt32RangesEnum(te.ReservedRanges, num) {
				out = append(out, fmt.Sprintf("proto-check: %s: enum value %s is removed but its number %d is not reserved in %s in the tree", tag, be.FullName, num, parent))
			}
			if !te.ReservedNames[name] {
				out = append(out, fmt.Sprintf("proto-check: %s: enum value %s is removed but its name %q is not reserved in %s in the tree", tag, be.FullName, name, parent))
			}
		case "message", "enum", "service", "rpc":
			for _, tk := range treeKinds[be.FullName] {
				if tk != be.Kind {
					out = append(out, fmt.Sprintf("proto-check: %s: full name %s was a %s and is reused in the tree as a %s", tag, be.FullName, be.Kind, tk))
				}
			}
		}
	}
	// CHANGELOG: each removed element the list names, per base that holds it,
	// needs a BREAKING entry naming its full proto name in backticks.
	for _, r := range rem.all {
		key := removalKey(r.Kind, r.FullName)
		if _, inBase := base.Elements[key]; !inBase {
			continue
		}
		if _, inTree := tree.Elements[key]; inTree {
			continue
		}
		if !changelogHasBreakingName(changelog, r.FullName, baseVer) {
			out = append(out, fmt.Sprintf("proto-check: %s: %s %s is removed but CHANGELOG.md has no BREAKING entry naming `%s` in [Unreleased] or a section newer than %s", tag, r.Kind, r.FullName, r.FullName, tag))
		}
	}
	return out
}
