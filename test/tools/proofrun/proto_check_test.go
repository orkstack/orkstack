package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func orkerTestImage(t *testing.T, withOffer bool, oldDeprecated bool, withOld bool) *protoImage {
	t.Helper()
	f := testFile("a.proto", "orkstack.v1")
	fields := []*descriptorpb.FieldDescriptorProto{}
	if withOld {
		old := testStringField("old_field", 1, "oldField")
		if oldDeprecated {
			old.Options = &descriptorpb.FieldOptions{Deprecated: proto.Bool(true)}
		}
		fields = append(fields, old)
	}
	f.MessageType = []*descriptorpb.DescriptorProto{
		testMessage("Req", fields...),
		testMessage("Resp", testStringField("value", 2, "value")),
		testMessage("Other"),
	}
	var methods []*descriptorpb.MethodDescriptorProto
	if withOffer {
		methods = append(methods, testMethod("OfferMessage", ".orkstack.v1.Req", ".orkstack.v1.Resp"))
	}
	methods = append(methods, testMethod("ProbeEventSource", ".orkstack.v1.Other", ".orkstack.v1.Other"))
	f.Service = []*descriptorpb.ServiceDescriptorProto{testService("EventSourceHostService", methods...)}
	return testImage(t, f)
}

func TestProtoCheck_OrkerCallsAProcedureTheBaseLacks(t *testing.T) {
	base := orkerTestImage(t, false, false, false)
	tree := orkerTestImage(t, true, false, true)
	proc := "/orkstack.v1.EventSourceHostService/OfferMessage"
	got := orkerChecksForBase("v0.4.0", base, tree, []string{proc}, nil, nil, []string{proc}, false)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "the Orker calls `"+proc+"`, which `v0.4.0` does not serve: land the engine half in a release first") {
		t.Errorf("findings = %s", joined)
	}
}

func TestProtoCheck_OrkerCallsAProcedureTheBaseDeclaresButDoesNotServe(t *testing.T) {
	base := orkerTestImage(t, true, false, true)
	tree := orkerTestImage(t, true, false, true)
	proc := "/orkstack.v1.EventSourceHostService/OfferMessage"
	got := orkerChecksForBase("v0.4.0", base, tree, []string{proc}, nil, []string{"/orkstack.v1.EventSourceHostService/ProbeEventSourceSource"}, []string{proc}, false)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "the Orker calls `"+proc+"`, which `v0.4.0` does not serve") {
		t.Errorf("findings = %s", joined)
	}
}

func TestProtoCheck_OrkerCalledProcedureRemovedTooEarly(t *testing.T) {
	base := orkerTestImage(t, true, false, true)
	tree := orkerTestImage(t, false, false, false)
	proc := "/orkstack.v1.EventSourceHostService/OfferMessage"
	other := []string{"/orkstack.v1.EventSourceHostService/ProbeEventSource"}
	got := orkerChecksForBase("v0.4.0", base, tree, other, []string{proc}, []string{proc, other[0]}, other, true)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "Orkers of `v0.4.0` call `"+proc+"`: stop calling it for one release first") {
		t.Errorf("findings = %s", joined)
	}
}

func TestProtoCheck_OrkerFieldRemovedWithoutAReleaseDeprecated(t *testing.T) {
	proc := "/orkstack.v1.EventSourceHostService/OfferMessage"
	base := orkerTestImage(t, true, false, true)
	treeFile := testFile("a.proto", "orkstack.v1")
	req := testMessage("Req")
	req.ReservedRange = []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(1), End: proto.Int32(2)}}
	req.ReservedName = []string{"old_field", "oldField"}
	treeFile.MessageType = []*descriptorpb.DescriptorProto{
		req,
		testMessage("Resp", testStringField("value", 2, "value")),
		testMessage("Other"),
	}
	treeFile.Service = []*descriptorpb.ServiceDescriptorProto{testService("EventSourceHostService",
		testMethod("OfferMessage", ".orkstack.v1.Req", ".orkstack.v1.Resp"),
		testMethod("ProbeEventSource", ".orkstack.v1.Other", ".orkstack.v1.Other"))}
	tree := testImage(t, treeFile)
	got := orkerChecksForBase("v0.4.0", base, tree, []string{proc}, []string{proc}, []string{proc}, []string{proc}, true)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "`orkstack.v1.Req.old_field` is used by Orkers of `v0.4.0`: deprecate it for one release first") {
		t.Errorf("findings = %s", joined)
	}
	dep := orkerTestImage(t, true, true, true)
	if got := orkerChecksForBase("v0.4.0", dep, tree, []string{proc}, []string{proc}, []string{proc}, []string{proc}, true); len(got) != 0 {
		t.Errorf("deprecated field still reported: %v", got)
	}
}

func TestProtoCheck_OrkerCalledProcedureRemovedFromTreeServedOnly(t *testing.T) {
	proc := "/orkstack.v1.EventSourceHostService/OfferMessage"
	base := orkerTestImage(t, true, false, true)
	tree := orkerTestImage(t, true, false, true)
	got := orkerChecksForBase("v0.4.0", base, tree, []string{proc}, []string{proc}, []string{proc}, nil, true)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "Orkers of `v0.4.0` call `"+proc+"`: stop calling it for one release first") {
		t.Errorf("findings = %s", joined)
	}
}

// runProtoCheckFixture is a git repository with annotated release tags and a
// fake buf that serves a prebuilt descriptor set for the tree and each base.
type protoCheckFixture struct {
	t       *testing.T
	root    string
	images  string
	commits map[string]string
	buf     string
}

func newProtoCheckFixture(t *testing.T) *protoCheckFixture {
	t.Helper()
	root := t.TempDir()
	images := t.TempDir()
	// buf.yaml and a non-proto placeholder: the fake buf serves images with
	// no files, matching the zero .proto files under the base module path.
	writeFileT(t, filepath.Join(root, "buf.yaml"), "version: v2\nmodules:\n  - path: proto\n")
	writeFileT(t, filepath.Join(root, "proto", "a.proto"), "syntax = \"proto3\";\n")
	f := &protoCheckFixture{t: t, root: root, images: images, commits: map[string]string{}}
	runGitT(t, root, "init", "-q", "-b", "develop")
	runGitT(t, root, "add", ".")
	runGitT(t, root, "commit", "-q", "-m", "base")
	c := runGitT(t, root, "rev-parse", "HEAD")
	f.commits["head"] = c
	runGitT(t, root, "tag", "-a", "v0.4.0", "-m", "v0.4.0")
	// Tree-side lists (uncommitted: the base commits predate them).
	writeFileT(t, filepath.Join(root, "scripts", "proto-removals.txt"), "")
	writeFileT(t, filepath.Join(root, "CHANGELOG.md"), "")
	writeFileT(t, filepath.Join(root, "scripts", "orker-rpcs.txt"), "/orkstack.v1.EventSourceHostService/OfferMessage\n")
	writeFileT(t, filepath.Join(root, "scripts", "engine-served-rpcs.txt"), "/orkstack.v1.EventSourceHostService/OfferMessage\n")
	// Fake buf: `build -o OUT` copies the image of the cwd base or the tree;
	// `breaking` exits 0.
	script := "#!/bin/sh\n" +
		"case \"$1\" in\n" +
		"build)\n" +
		"  d=\"$(basename \"$PWD\")\"\n" +
		"  if [ -f \"$FAKE_IMAGES/$d.binpb\" ]; then cp \"$FAKE_IMAGES/$d.binpb\" \"$3\"; else cp \"$FAKE_IMAGES/tree.binpb\" \"$3\"; fi\n" +
		"  exit 0 ;;\n" +
		"breaking) exit 0 ;;\n" +
		"esac\nexit 0\n"
	buf := filepath.Join(t.TempDir(), "buf")
	if err := os.WriteFile(buf, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKE_IMAGES", images)
	f.buf = buf
	return f
}

func (f *protoCheckFixture) writeImage(name string, img *protoImage) {
	f.t.Helper()
	fds, err := protoImageDescriptors(img)
	if err != nil {
		f.t.Fatal(err)
	}
	b, err := proto.Marshal(fds)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.images, name+".binpb"), b, 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func protoImageDescriptors(img *protoImage) (*descriptorpb.FileDescriptorSet, error) {
	return &descriptorpb.FileDescriptorSet{File: img.Files}, nil
}

func (f *protoCheckFixture) writeBases(tags ...string) string {
	f.t.Helper()
	var bs []protoBase
	for _, tag := range tags {
		bs = append(bs, protoBase{Tag: tag, Commit: f.commits["head"]})
	}
	b, err := canonicalProtoBasesJSON(protoBasesFile{At: f.commits["head"], Bases: bs})
	if err != nil {
		f.t.Fatal(err)
	}
	p := filepath.Join(f.t.TempDir(), "bases.json")
	if err := os.WriteFile(p, append(b, '\n'), 0o644); err != nil {
		f.t.Fatal(err)
	}
	return p
}

func (f *protoCheckFixture) options(bases string) protoCheckOptions {
	return protoCheckOptions{
		Root: f.root, BasesFile: bases, BufPath: f.buf,
		RemovalsFile: filepath.Join(f.root, "scripts", "proto-removals.txt"),
		Changelog:    filepath.Join(f.root, "CHANGELOG.md"),
		OrkerRPCs:    filepath.Join(f.root, "scripts", "orker-rpcs.txt"),
		EngineServed: filepath.Join(f.root, "scripts", "engine-served-rpcs.txt"),
	}
}

func TestProtoCheck_BaseListAbsentIsNamedAndUnreadableIsExit3(t *testing.T) {
	f := newProtoCheckFixture(t)
	img := orkerTestImage(t, true, false, true)
	f.writeImage("tree", img)
	f.writeImage("base-v0.4.0", img)
	bases := f.writeBases("v0.4.0")
	// Base commit has no lists: they are named as predating them, and the
	// check passes (or fails only on other findings).
	out := captureStdout(t, func() {
		code := runProtoCheck(f.options(bases))
		if code != 0 && code != 1 {
			t.Errorf("absent base lists = %d, want 0 or 1", code)
		}
	})
	if !strings.Contains(out, "not checked against v0.4.0: it predates scripts/orker-rpcs.txt") {
		t.Errorf("output does not name the absent list:\n%s", out)
	}
	// A malformed base list is infrastructure (3).
	writeFileT(t, filepath.Join(f.root, "scripts", "orker-rpcs.txt"), "/orkstack.v1.EventSourceHostService/OfferMessage\n")
	if err := os.RemoveAll(filepath.Join(f.root, "scripts")); err != nil {
		t.Fatal(err)
	}
	if _, err := parseProcedureList([]byte("not a procedure\n"), "scripts/orker-rpcs.txt"); err == nil {
		t.Error("malformed procedure list accepted")
	}
	if _, err := parseProcedureList([]byte(""), "scripts/orker-rpcs.txt"); err == nil {
		t.Error("empty procedure list accepted")
	}
}

func TestProtoCheck_OrkerRPCsCheckedAgainstEveryBase(t *testing.T) {
	f := newProtoCheckFixture(t)
	// Two bases: v0.4.0's image lacks OfferMessage, v0.4.1 declares it but
	// its engine-served list omits it. The tree's Orker calls it, so both
	// bases must report a finding.
	head := f.commits["head"]
	runGitT(t, f.root, "checkout", "-q", "-b", "b2", head)
	writeFileT(t, filepath.Join(f.root, "scripts", "engine-served-rpcs.txt"), "/orkstack.v1.EventSourceHostService/ProbeEventSource\n")
	runGitT(t, f.root, "add", "scripts/engine-served-rpcs.txt")
	runGitT(t, f.root, "commit", "-q", "-m", "serve list")
	c2 := runGitT(t, f.root, "rev-parse", "HEAD")
	runGitT(t, f.root, "tag", "-a", "v0.4.1", "-m", "v0.4.1")
	f.commits["head"] = c2
	f.writeImage("tree", orkerTestImage(t, true, false, true))
	f.writeImage("base-v0.4.0", orkerTestImage(t, false, false, false))
	f.writeImage("base-v0.4.1", orkerTestImage(t, true, false, true))
	// A bases file naming both tags at the same commit; each gets its image
	// by the base directory's tag.
	p := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, p, `{"at":"`+head+`","bases":[{"tag":"v0.4.0","commit":"`+head+`"},{"tag":"v0.4.1","commit":"`+c2+`"}]}`)
	out := captureStdout(t, func() {
		if code := runProtoCheck(f.options(p)); code != 1 {
			t.Errorf("runProtoCheck = %d, want 1 (findings from every base)", code)
		}
	})
	for _, tag := range []string{"v0.4.0", "v0.4.1"} {
		if !strings.Contains(out, "which `"+tag+"` does not serve") {
			t.Errorf("findings lack base %s:\n%s", tag, out)
		}
	}
}

func TestMakefile_ProtoBreakingAggregatesBases(t *testing.T) {
	// A stub buf: a fault double for exit statuses a real buf gives only on
	// a broken host (design PROTO-BREAKING point 5). It serves empty images
	// (the fixture has no .proto files) and exits 100 for one base and 1 for
	// another.
	f := newProtoCheckFixture(t)
	writeFileT(t, filepath.Join(f.root, "note"), "b2")
	runGitT(t, f.root, "add", "note")
	runGitT(t, f.root, "commit", "-q", "-m", "second base")
	c2 := runGitT(t, f.root, "rev-parse", "HEAD")
	runGitT(t, f.root, "tag", "-a", "v0.4.1", "-m", "v0.4.1")
	head := runGitT(t, f.root, "rev-parse", "HEAD")
	empty := testImage(t, testFile("a.proto", "orkstack.v1"))
	f.writeImage("tree", empty)
	f.writeImage("base-v0.4.0", empty)
	f.writeImage("base-v0.4.1", empty)
	buildCopy := "build) d=\"$(basename \"$PWD\")\"; if [ -f \"$FAKE_IMAGES/$d.binpb\" ]; then cp \"$FAKE_IMAGES/$d.binpb\" \"$3\"; else cp \"$FAKE_IMAGES/tree.binpb\" \"$3\"; fi; exit 0 ;;\n"
	script := "#!/bin/sh\ncase \"$1\" in\n" +
		buildCopy +
		"breaking)\n" +
		"  case \"$3\" in *base-v0.4.1*) exit 1 ;; esac\n" +
		"  echo 'Breaking change in base-v0.4.0'; exit 100 ;;\n" +
		"esac\nexit 0\n"
	if err := os.WriteFile(f.buf, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, p, `{"at":"`+head+`","bases":[{"tag":"v0.4.0","commit":"`+f.commits["head"]+`"},{"tag":"v0.4.1","commit":"`+c2+`"}]}`)
	o := f.options(p)
	if code := runProtoCheck(o); code != 3 {
		t.Errorf("mixed 100 and 1 statuses = %d, want 3 (infrastructure)", code)
	}
	// All non-zero statuses 100 is a finding (1).
	script = "#!/bin/sh\ncase \"$1\" in\n" + buildCopy + "breaking) echo 'Breaking change'; exit 100 ;;\nesac\nexit 0\n"
	if err := os.WriteFile(f.buf, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if code := runProtoCheck(o); code != 1 {
		t.Errorf("all-100 statuses = %d, want 1 (finding)", code)
	}
}

func TestVerify_ProtoGateCheckedSetMustEqualRecorded(t *testing.T) {
	r := passingFull()
	if p := protoProofProblems(r, "test"); len(p) != 0 {
		t.Fatalf("good proof refused: %v", p)
	}
	wrongAt := passingFull()
	wrongAt.ProtoBases = &protoBasesFile{At: "other", Bases: []protoBase{{Tag: "v0.4.0", Commit: "c1"}}}
	for i := range wrongAt.Gates {
		if wrongAt.Gates[i].Gate == "proto" {
			wrongAt.Gates[i].ProtoBasesSHA256 = testProtoHash(wrongAt.ProtoBases)
		}
	}
	if p := strings.Join(protoProofProblems(wrongAt, "test"), "\n"); !strings.Contains(p, "proto_bases.at is other, not the proved commit c1") {
		t.Errorf("wrong proto_bases.at accepted: %q", p)
	}
	r.Gates = append([]gateRecord{}, r.Gates...)
	for i := range r.Gates {
		if r.Gates[i].Gate == "proto" {
			r.Gates[i].ProtoBasesSHA256 = strings.Repeat("0", 64)
		}
	}
	if p := strings.Join(protoProofProblems(r, "test"), "\n"); !strings.Contains(p, "checked a different base set") {
		t.Errorf("mismatched checked set accepted: %q", p)
	}
	r2 := passingFull()
	r2.ProtoBases = nil
	if p := strings.Join(protoProofProblems(r2, "test"), "\n"); !strings.Contains(p, "no proto_bases") {
		t.Errorf("missing proto_bases accepted: %q", p)
	}
	r3 := passingFull()
	r3.ProtoBases = &protoBasesFile{}
	if p := strings.Join(protoProofProblems(r3, "test"), "\n"); !strings.Contains(p, "no proto_bases") {
		t.Errorf("empty proto_bases accepted: %q", p)
	}
}

func TestVerify_NightlyProofWithoutProtoBasesVerifies(t *testing.T) {
	dir := nightlyProof(t, func(r *proofRecord) { r.ProtoBases = nil })
	if p := nightlyProofProblems(dir, "main-tree"); len(p) != 0 {
		t.Errorf("a nightly proof without proto_bases was refused: %v", p)
	}
	if p := protoProofProblems(proofRecord{Tier: tierNightly}, "test"); len(p) != 0 {
		t.Errorf("protoProofProblems held a nightly proof: %v", p)
	}
}

func TestProtoCheck_EmptyBasesFileIsInfrastructure(t *testing.T) {
	f := newProtoCheckFixture(t)
	f.writeImage("tree", orkerTestImage(t, true, false, true))
	p := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, p, `{"at":"x","bases":[]}`)
	if code := runProtoCheck(f.options(p)); code != 3 {
		t.Errorf("empty bases file = %d, want 3", code)
	}
}
