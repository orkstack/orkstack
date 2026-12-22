package main

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestProtoRemovals_ParseAndFormat(t *testing.T) {
	in := `remove field orkstack.v1.StreamTaskLogsRequest.from_seq | fromSeq | no reader holds it
remove rpc orkstack.v1.SystemService.UpdateImagePolicy | UpdateImagePolicy | no strict reader
`
	rs, err := parseProtoRemovals([]byte(in))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(rs) != 2 || rs[0].Kind != "field" || rs[0].FullName != "orkstack.v1.StreamTaskLogsRequest.from_seq" || rs[0].UserFacing != "fromSeq" || rs[0].Line != 1 {
		t.Fatalf("parsed %+v", rs)
	}
	out := formatProtoRemovals(rs)
	if string(out) != in {
		t.Errorf("format:\n%s\nwant:\n%s", out, in)
	}
	rs2, err := parseProtoRemovals(out)
	if err != nil {
		t.Fatalf("reparse: %v", err)
	}
	for i := range rs {
		rs[i].Line, rs2[i].Line = 0, 0
		if rs[i] != rs2[i] {
			t.Errorf("round trip line %d: %+v vs %+v", i, rs[i], rs2[i])
		}
	}
	// Blank lines are ignored and CRLF is accepted.
	if _, err := parseProtoRemovals([]byte("remove enum p.E | E | gone\r\n\r\n")); err != nil {
		t.Errorf("blank/CRLF parse: %v", err)
	}
}

func TestProtoRemovals_Refusals(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{"unknown kind", "remove widget p.W | W | why\n", "line 1: unknown kind"},
		{"duplicate element", "remove message p.M | M | why\nremove message p.M | M | other\n", "line 2: message p.M is already listed on line 1"},
		{"missing column", "remove message p.M | M\n", "line 1: want 3 columns"},
		{"empty reason", "remove message p.M | M |   \n", "line 1: the reason is empty"},
		{"no remove word", "delete message p.M | M | why\n", "line 1: want"},
		{"line number later", "\n\nremove bogus p.X | X | why\n", "line 3: unknown kind"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseProtoRemovals([]byte(tc.in))
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q lacks %q", err, tc.want)
			}
		})
	}
}

func TestProtoRemovals_UnlistedRemovalFails(t *testing.T) {
	baseFile := testFile("a.proto", "orkstack.v1")
	baseFile.MessageType = []*descriptorpb.DescriptorProto{testMessage("M", testStringField("f", 1, "f"))}
	base := testImage(t, baseFile)
	treeFile := testFile("a.proto", "orkstack.v1")
	m := testMessage("M")
	m.ReservedRange = []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(1), End: proto.Int32(2)}}
	m.ReservedName = []string{"f"}
	treeFile.MessageType = []*descriptorpb.DescriptorProto{m}
	tree := testImage(t, treeFile)
	got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), newRemovalSet(nil), "")
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "field orkstack.v1.M.f") || !strings.Contains(joined, "not covered by scripts/proto-removals.txt") {
		t.Errorf("findings = %s", joined)
	}
}

func TestProtoRemovals_RPCLineCoversItsOwnMessagesOnly(t *testing.T) {
	mk := func(withM, withA, withB bool) *protoImage {
		f := testFile("a.proto", "orkstack.v1")
		var msgs []*descriptorpb.DescriptorProto
		if withA {
			msgs = append(msgs, testMessage("A"))
		}
		if withB {
			msgs = append(msgs, testMessage("B"))
		}
		msgs = append(msgs, testMessage("C"), testMessage("D"))
		f.MessageType = msgs
		var methods []*descriptorpb.MethodDescriptorProto
		if withM {
			methods = append(methods, testMethod("M", ".orkstack.v1.A", ".orkstack.v1.B"))
		}
		methods = append(methods, testMethod("N", ".orkstack.v1.A", ".orkstack.v1.D"))
		f.Service = []*descriptorpb.ServiceDescriptorProto{testService("S", methods...)}
		return testImage(t, f)
	}
	// M's request/responses are used by no other RPC: the rpc line covers
	// them (N uses A, so keep A and N in the tree).
	base := mk(true, true, true)
	tree := mk(false, true, false)
	rem := newRemovalSet([]protoRemoval{{Kind: "rpc", FullName: "orkstack.v1.S.M", UserFacing: "M", Reason: "gone"}})
	changelog := "## [0.5.0] - 2026-12-17\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.S.M`.\n"
	got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog)
	if len(got) != 0 {
		t.Errorf("rpc line did not cover its own messages: %v", got)
	}
	// If A is also used by N, the rpc line must not cover A's removal.
	tree2 := mk(false, false, false)
	got = removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree2, treeKindsByFullName(tree2), rem, changelog)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "message orkstack.v1.A") {
		t.Errorf("A (used by another RPC) was covered by M's rpc line: %s", joined)
	}
}

func TestProtoRemovals_ChangelogMatchIsTheBacktickedFullProtoName(t *testing.T) {
	full := "orkstack.v1.StreamTaskLogsRequest.from_seq"
	doc := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `" + full + "` and the user-facing fromSeq.\n"
	base := dist.Version{Major: 0, Minor: 4, Patch: 1}
	if !changelogHasBreakingName(doc, full, base) {
		t.Error("full proto name in backticks on a BREAKING line did not match")
	}
	if changelogHasBreakingName(doc, "fromSeq", base) {
		t.Error("a user-facing identifier matched")
	}
	plain := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed " + full + ".\n"
	if changelogHasBreakingName(plain, full, base) {
		t.Error("a plain (un-backticked) name matched")
	}
	notBreaking := "## [Unreleased]\n\n### Changed\n\n- Removed `" + full + "`.\n"
	if changelogHasBreakingName(notBreaking, full, base) {
		t.Error("a non-BREAKING line matched")
	}
	older := "## [0.4.1] - 2026-12-01\n\n### Changed\n\n- **BREAKING** Removed `" + full + "`.\n"
	if changelogHasBreakingName(older, full, base) {
		t.Error("a section equal to the base matched")
	}
}

func TestProtoRemovals_FieldNeedsItsJSONNameReserved(t *testing.T) {
	baseFile := testFile("a.proto", "orkstack.v1")
	baseFile.MessageType = []*descriptorpb.DescriptorProto{testMessage("M", testStringField("old_name", 2, "oldName"))}
	base := testImage(t, baseFile)
	mkTree := func(reserveJSON bool) *protoImage {
		f := testFile("a.proto", "orkstack.v1")
		m := testMessage("M")
		m.ReservedRange = []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(2), End: proto.Int32(3)}}
		m.ReservedName = []string{"old_name"}
		if reserveJSON {
			m.ReservedName = append(m.ReservedName, "oldName")
		}
		f.MessageType = []*descriptorpb.DescriptorProto{m}
		return testImage(t, f)
	}
	rem := newRemovalSet([]protoRemoval{{Kind: "field", FullName: "orkstack.v1.M.old_name", UserFacing: "oldName", Reason: "gone"}})
	changelog := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.M.old_name`.\n"
	got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, mkTree(false), treeKindsByFullName(mkTree(false)), rem, changelog)
	if joined := strings.Join(got, "\n"); !strings.Contains(joined, "JSON name") || !strings.Contains(joined, "oldName") {
		t.Errorf("findings = %s", joined)
	}
	tree := mkTree(true)
	if got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog); len(got) != 0 {
		t.Errorf("all reserved but findings = %v", got)
	}
}

func TestProtoRemovals_ReusedFullNameIsRefused(t *testing.T) {
	baseFile := testFile("a.proto", "orkstack.v1")
	baseFile.MessageType = []*descriptorpb.DescriptorProto{testMessage("Gone")}
	base := testImage(t, baseFile)
	treeFile := testFile("a.proto", "orkstack.v1")
	treeFile.EnumType = []*descriptorpb.EnumDescriptorProto{{Name: proto.String("Gone"), Value: []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("GONE_UNSPECIFIED"), Number: proto.Int32(0)}}}}
	tree := testImage(t, treeFile)
	rem := newRemovalSet([]protoRemoval{{Kind: "message", FullName: "orkstack.v1.Gone", UserFacing: "Gone", Reason: "gone"}})
	changelog := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.Gone`.\n"
	got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog)
	joined := strings.Join(got, "\n")
	if !strings.Contains(joined, "was a message") || !strings.Contains(joined, "as a enum") {
		t.Errorf("findings = %s", joined)
	}
}

func TestProtoRemovals_BackportBaseFindsItsEntryInANewerSectionAfterTheCut(t *testing.T) {
	full := "orkstack.v1.StreamTaskLogsRequest.from_seq"
	doc := "## [0.5.0] - 2026-12-17\n\n### Changed\n\n- **BREAKING** Removed `" + full + "` (fromSeq).\n"
	if !changelogHasBreakingName(doc, full, dist.Version{Major: 0, Minor: 4, Patch: 2}) {
		t.Error("a v0.4.2 base did not find its entry in [0.5.0]")
	}
	if changelogHasBreakingName(doc, full, dist.Version{Major: 0, Minor: 5, Patch: 0}) {
		t.Error("a v0.5.0 base found an entry in a section not newer than it")
	}
}

func TestProtoRemovals_SurvivesTheReleaseCut(t *testing.T) {
	full := "orkstack.v1.TaskLogChunk.truncated"
	doc := "## [0.5.0] - 2026-12-17\n\n### Changed\n\n- **BREAKING** Removed `" + full + "` (truncated).\n"
	if !changelogHasBreakingName(doc, full, dist.Version{Major: 0, Minor: 4, Patch: 1}) {
		t.Error("after the release cut the released section no longer satisfies the gate")
	}
}

func TestProtoRemovals_ReservedNameOrNumberCannotBeUnreserved(t *testing.T) {
	mk := func(keep bool) *protoImage {
		f := testFile("a.proto", "orkstack.v1")
		m := testMessage("M")
		m.ReservedRange = []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(4), End: proto.Int32(6)}}
		m.ReservedName = []string{"from_seq", "fromSeq"}
		if !keep {
			m.ReservedRange = nil
			m.ReservedName = []string{"from_seq"}
		}
		f.MessageType = []*descriptorpb.DescriptorProto{m}
		e := &descriptorpb.EnumDescriptorProto{Name: proto.String("E")}
		e.ReservedRange = []*descriptorpb.EnumDescriptorProto_EnumReservedRange{{Start: proto.Int32(7), End: proto.Int32(8)}}
		e.ReservedName = []string{"E_OLD"}
		if !keep {
			e.ReservedRange = nil
		}
		e.Value = []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)}}
		f.EnumType = []*descriptorpb.EnumDescriptorProto{e}
		return testImage(t, f)
	}
	base, tree := mk(true), mk(true)
	if p := reservedPreservationProblems(base, tree); len(p) != 0 {
		t.Errorf("unchanged reservations: %v", p)
	}
	bad := mk(false)
	p := strings.Join(reservedPreservationProblems(base, bad), "\n")
	if !strings.Contains(p, "no longer reserves the name \"fromSeq\"") || !strings.Contains(p, "number range [4, 6)") || !strings.Contains(p, "enum orkstack.v1.E no longer reserves number range [7, 8]") {
		t.Errorf("problems = %s", p)
	}
}

// TestProtoRemovals_EnumReservedRangeIsInclusive pins the descriptor API
// semantics: message field reserved ranges are [start, end), while an enum's
// EnumReservedRange is [start, end] (both endpoints inclusive), including a
// single-number reservation whose start equals its end.
func TestProtoRemovals_EnumReservedRangeIsInclusive(t *testing.T) {
	fieldRanges := []*descriptorpb.DescriptorProto_ReservedRange{{Start: proto.Int32(4), End: proto.Int32(6)}}
	for n, want := range map[int32]bool{3: false, 4: true, 5: true, 6: false, 7: false} {
		if got := inInt32Ranges(fieldRanges, n); got != want {
			t.Errorf("field range [4, 6) contains %d = %v, want %v", n, got, want)
		}
	}
	enumRanges := []*descriptorpb.EnumDescriptorProto_EnumReservedRange{
		{Start: proto.Int32(7), End: proto.Int32(8)},
		{Start: proto.Int32(11), End: proto.Int32(11)},
	}
	for n, want := range map[int32]bool{6: false, 7: true, 8: true, 9: false, 10: false, 11: true, 12: false} {
		if got := inInt32RangesEnum(enumRanges, n); got != want {
			t.Errorf("enum range [7, 8] / [11, 11] contains %d = %v, want %v", n, got, want)
		}
	}
	if !enumRangeCoveredBy(enumRanges, 7, 8) || !enumRangeCoveredBy(enumRanges, 11, 11) {
		t.Error("an inclusive enum reservation does not cover its own range")
	}
	if enumRangeCoveredBy(enumRanges, 7, 9) || enumRangeCoveredBy(enumRanges, 6, 8) {
		t.Error("an enum reservation covered a number outside its inclusive range")
	}
	if !enumRangeCoveredBy([]*descriptorpb.EnumDescriptorProto_EnumReservedRange{
		{Start: proto.Int32(7), End: proto.Int32(7)}, {Start: proto.Int32(8), End: proto.Int32(8)},
	}, 7, 8) {
		t.Error("adjacent inclusive enum reservations did not cover the range")
	}
	// The preservation check notices dropping only the inclusive upper end.
	mk := func(end int32) *protoImage {
		f := testFile("a.proto", "orkstack.v1")
		e := &descriptorpb.EnumDescriptorProto{Name: proto.String("E")}
		e.ReservedRange = []*descriptorpb.EnumDescriptorProto_EnumReservedRange{{Start: proto.Int32(7), End: proto.Int32(end)}}
		e.Value = []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)}}
		f.EnumType = []*descriptorpb.EnumDescriptorProto{e}
		return testImage(t, f)
	}
	if p := reservedPreservationProblems(mk(8), mk(8)); len(p) != 0 {
		t.Errorf("unchanged inclusive enum reservation: %v", p)
	}
	if p := strings.Join(reservedPreservationProblems(mk(8), mk(7)), "\n"); !strings.Contains(p, "number range [7, 8]") {
		t.Errorf("dropping the upper inclusive endpoint was not refused: %q", p)
	}
}

func TestProtoRemovals_RemovingHighestEnumValueInReservedRange(t *testing.T) {
	baseFile := testFile("a.proto", "orkstack.v1")
	baseFile.EnumType = []*descriptorpb.EnumDescriptorProto{{
		Name: proto.String("E"),
		Value: []*descriptorpb.EnumValueDescriptorProto{
			{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)},
			{Name: proto.String("E_ONE"), Number: proto.Int32(1)},
			{Name: proto.String("E_TWO"), Number: proto.Int32(2)},
		},
	}}
	base := testImage(t, baseFile)
	mkTree := func(ranges []*descriptorpb.EnumDescriptorProto_EnumReservedRange) *protoImage {
		f := testFile("a.proto", "orkstack.v1")
		f.EnumType = []*descriptorpb.EnumDescriptorProto{{
			Name:          proto.String("E"),
			ReservedRange: ranges,
			ReservedName:  []string{"E_TWO"},
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("E_ONE"), Number: proto.Int32(1)},
			},
		}}
		return testImage(t, f)
	}
	rem := newRemovalSet([]protoRemoval{{Kind: "enum_value", FullName: "orkstack.v1.E.E_TWO", UserFacing: "E_TWO", Reason: "gone"}})
	changelog := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.E.E_TWO`.\n"
	for name, ranges := range map[string][]*descriptorpb.EnumDescriptorProto_EnumReservedRange{
		"single number at the top": {{Start: proto.Int32(2), End: proto.Int32(2)}},
		"range ending at the top":  {{Start: proto.Int32(1), End: proto.Int32(2)}},
	} {
		tree := mkTree(ranges)
		if got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog); len(got) != 0 {
			t.Errorf("%s: removed highest enum value in an inclusive reserved range: %v", name, got)
		}
	}
	for name, ranges := range map[string][]*descriptorpb.EnumDescriptorProto_EnumReservedRange{
		"below": {{Start: proto.Int32(1), End: proto.Int32(1)}},
		"above": {{Start: proto.Int32(3), End: proto.Int32(3)}},
	} {
		tree := mkTree(ranges)
		p := strings.Join(removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog), "\n")
		if !strings.Contains(p, "number 2 is not reserved") {
			t.Errorf("%s reservation accepted for removed enum value 2: %q", name, p)
		}
	}
}

func TestProtoRemovals_UnparsableOrPartialBaseIsInfrastructure(t *testing.T) {
	cases := []string{
		`not json`,
		`{"at":"c1","bases":[]}`,
		`{"at":"c1","bases":[{"tag":"0.4.0","commit":"0123456789012345678901234567890123456789"}]}`,
		`{"at":"c1","bases":[{"tag":"v0.4.0","commit":"bad"}]}`,
	}
	for _, body := range cases {
		p := filepath.Join(t.TempDir(), "bases.json")
		writeFileT(t, p, body)
		if _, err := readProtoBasesFile(p); err == nil {
			t.Errorf("accepted malformed bases file %s", body)
		}
		root := newTestRoot(t, "", "", "/orkstack.v1.A/B", "/orkstack.v1.A/B")
		buf := fakeBufScript(t, fakeBufAcceptingEdits())
		o := protoCheckOptions{Root: root, BasesFile: p, BufPath: buf, RemovalsFile: filepath.Join(root, "scripts", "proto-removals.txt"), Changelog: filepath.Join(root, "CHANGELOG.md"), OrkerRPCs: filepath.Join(root, "scripts", "orker-rpcs.txt"), EngineServed: filepath.Join(root, "scripts", "engine-served-rpcs.txt")}
		if code := runProtoCheck(o); code != 3 {
			t.Errorf("runProtoCheck(%s) = %d, want 3", body, code)
		}
	}
	// A well-formed bases file whose commit is not local is infrastructure.
	root := newTestRoot(t, "", "", "/orkstack.v1.A/B", "/orkstack.v1.A/B")
	p := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, p, `{"at":"`+strings.Repeat("0", 40)+`","bases":[{"tag":"v0.4.0","commit":"`+strings.Repeat("1", 40)+`"}]}`)
	buf := fakeBufScript(t, fakeBufAcceptingEdits())
	o := protoCheckOptions{Root: root, BasesFile: p, BufPath: buf, RemovalsFile: filepath.Join(root, "scripts", "proto-removals.txt"), Changelog: filepath.Join(root, "CHANGELOG.md"), OrkerRPCs: filepath.Join(root, "scripts", "orker-rpcs.txt"), EngineServed: filepath.Join(root, "scripts", "engine-served-rpcs.txt")}
	if code := runProtoCheck(o); code != 3 {
		t.Errorf("runProtoCheck with missing base commit = %d, want 3", code)
	}
}

func FuzzParseProtoRemovals(f *testing.F) {
	seeds := []string{
		"",
		"remove field orkstack.v1.M.f | f | reason\n",
		"remove message p.M | M | reason\nremove message p.M | M | reason\n",
		"remove widget p.W | W | reason\n",
		"remove message p.M | M\n",
		"remove message p.M | M | \n",
		"line with no columns\n",
		"remove service p.S | S | reason\r\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		rs, err := parseProtoRemovals(in)
		if err != nil {
			m := regexp.MustCompile(`line ([0-9]+):`).FindStringSubmatch(err.Error())
			if m == nil {
				t.Fatalf("refusal %q names no line number", err)
			}
			var n int
			fmt.Sscanf(m[1], "%d", &n)
			max := strings.Count(string(in), "\n") + 1
			if n < 1 || n > max {
				t.Fatalf("refusal names line %d, input has %d lines: %q", n, max, err)
			}
			return
		}
		// Accepted input re-serialises to bytes that parse to the same lines.
		out := formatProtoRemovals(rs)
		rs2, err2 := parseProtoRemovals(out)
		if err2 != nil {
			t.Fatalf("formatted output refused: %v\n%s", err2, out)
		}
		if len(rs) != len(rs2) {
			t.Fatalf("reparse count %d, want %d", len(rs2), len(rs))
		}
		for i := range rs {
			a, b := rs[i], rs2[i]
			a.Line, b.Line = 0, 0
			if a != b {
				t.Fatalf("round trip line %d: %+v vs %+v", i, a, b)
			}
		}
		// No accepted input has a duplicate element.
		seen := map[string]bool{}
		for _, r := range rs {
			if seen[r.FullName] {
				t.Fatalf("duplicate %s accepted", r.FullName)
			}
			seen[r.FullName] = true
		}
	})
}

// rewriteHeadingLayout changes every Markdown heading outside a code fence to
// another valid spelling: leading spaces, extra spaces after the hashes and a
// closing run of hashes.
func rewriteHeadingLayout(doc string) string {
	var b strings.Builder
	var fence markdownFence
	re := regexp.MustCompile(`^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$`)
	for _, line := range strings.Split(doc, "\n") {
		if fence.consume(line) {
			b.WriteString(line + "\n")
			continue
		}
		if !fence.open {
			if m := re.FindStringSubmatch(line); m != nil {
				b.WriteString("  " + m[1] + "   " + m[2] + "  ##\n")
				continue
			}
		}
		b.WriteString(line + "\n")
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func FuzzChangelogBreakingNames(f *testing.F) {
	seeds := []string{
		"## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.M.f`.\n",
		"## [0.5.0] - 2026-12-17\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.M.f`.\n",
		"## [0.4.1]\n### Changed\n- **BREAKING** Removed orkstack.v1.M.f\n",
		"## [Unreleased]\n\n### Changed\n\n~~~\n- **BREAKING** Removed `orkstack.v1.M.f`.\n~~~\n",
		"",
	}
	for _, s := range seeds {
		f.Add([]byte(s), "orkstack.v1.M.f")
	}
	f.Fuzz(func(t *testing.T, docb []byte, full string) {
		doc := string(docb)
		if full == "" || strings.ContainsAny(full, "`\n\r") {
			return
		}
		// No panic.
		_ = changelogHasBreakingName(doc, full, dist.Version{Major: 0, Minor: 4, Patch: 1})
		// Blank lines and heading layout do not change the sections found.
		secs := changelogSections(doc)
		flat := make([]string, 0, len(secs))
		for _, s := range secs {
			flat = append(flat, s.Heading)
		}
		_ = flat
		noBlank := strings.Join(strings.Fields(strings.ReplaceAll(doc, "\n\n", "\n")), "\n")
		// Adding blank lines anywhere keeps the same version sections.
		withBlanks := strings.ReplaceAll(doc, "\n", "\n\n")
		a, b := changelogSections(withBlanks), changelogSections(doc)
		if len(a) != len(b) {
			t.Fatalf("blank lines changed section count: %d vs %d", len(a), len(b))
		}
		for i := range a {
			if a[i].Heading != b[i].Heading || a[i].Unreleased != b[i].Unreleased || a[i].Version != b[i].Version {
				t.Fatalf("blank lines changed section %d: %+v vs %+v", i, a[i], b[i])
			}
		}
		// Heading layout does not change the version sections found either.
		layout := rewriteHeadingLayout(doc)
		c := changelogSections(layout)
		if len(c) != len(b) {
			t.Fatalf("heading layout changed section count: %d vs %d\n%s", len(c), len(b), layout)
		}
		for i := range c {
			if c[i].Heading != b[i].Heading || c[i].Unreleased != b[i].Unreleased || c[i].Version != b[i].Version {
				t.Fatalf("heading layout changed section %d: %+v vs %+v", i, c[i], b[i])
			}
		}
		// A full proto name only matches inside backticks on a BREAKING line.
		lineKey := "\n\n### Changed\n\n"
		inBackticks := "## [Unreleased]" + lineKey + "- **BREAKING** Removed `" + full + "`.\n"
		plain := "## [Unreleased]" + lineKey + "- **BREAKING** Removed " + full + ".\n"
		if strings.ContainsAny(full, "\n") {
			return
		}
		if !changelogHasBreakingName(inBackticks, full, dist.Version{Major: 0, Minor: 4}) {
			t.Fatalf("backticked full name did not match")
		}
		if changelogHasBreakingName(plain, full, dist.Version{Major: 0, Minor: 4}) {
			t.Fatalf("plain full name matched")
		}
		_ = noBlank
	})
}

func TestChangelog_TildeFenceDoesNotSatisfyBreakingEntry(t *testing.T) {
	full := "orkstack.v1.TaskLogChunk.truncated"
	base := dist.Version{Major: 0, Minor: 4}
	fenced := "## [Unreleased]\n\n### Changed\n\n~~~\n- **BREAKING** Removed `" + full + "`.\n~~~\n"
	if changelogHasBreakingName(fenced, full, base) {
		t.Error("a BREAKING line inside a tilde fence satisfied the changelog check")
	}
	// A heading inside a tilde fence is fenced text, not a new section.
	headingInFence := "## [Unreleased]\n\n~~~\n## [0.5.0] - 2026-12-17\n- **BREAKING** Removed `" + full + "`.\n~~~\n"
	if secs := changelogSections(headingInFence); len(secs) != 1 || !secs[0].Unreleased {
		t.Errorf("a heading inside a tilde fence became a section: %+v", secs)
	}
	// A real entry outside the fence still counts.
	withReal := fenced + "\n- **BREAKING** Removed `" + full + "`.\n"
	if !changelogHasBreakingName(withReal, full, base) {
		t.Error("a real BREAKING entry after a tilde fence did not count")
	}
}

func TestChangelog_CommonMarkFenceLengthAndIndent(t *testing.T) {
	full := "orkstack.v1.TaskLogChunk.truncated"
	base := dist.Version{Major: 0, Minor: 4}
	// A shorter closing run does not close a longer fence; the BREAKING entry
	// between them is fenced content.
	shorterClose := "## [Unreleased]\n\n~~~~\n~~~\n- **BREAKING** Removed `" + full + "`.\n~~~~\n"
	if changelogHasBreakingName(shorterClose, full, base) {
		t.Error("a shorter closing fence closed the code block")
	}
	// A tilde fence does not close a backtick fence (nor the reverse).
	wrongChar := "## [Unreleased]\n\n````\n~~~\n- **BREAKING** Removed `" + full + "`.\n~~~~\n"
	if changelogHasBreakingName(wrongChar, full, base) {
		t.Error("a fence of another character closed the code block")
	}
	// Up to three leading spaces are a fence; four are indented code, not a
	// fence, so a later BREAKING line is outside it.
	threeSpace := "## [Unreleased]\n\n   ~~~\n- **BREAKING** Removed `" + full + "`.\n   ~~~\n"
	if changelogHasBreakingName(threeSpace, full, base) {
		t.Error("a three-space tilde fence did not hide its content")
	}
	fourSpace := "## [Unreleased]\n\n    ~~~\n- **BREAKING** Removed `" + full + "`.\n    ~~~\n"
	if !changelogHasBreakingName(fourSpace, full, base) {
		t.Error("a four-space-indented fence line was treated as a CommonMark fence")
	}
}

func TestProtoRemovals_Subsumption(t *testing.T) {
	baseFile := testFile("a.proto", "orkstack.v1")
	outer := testMessage("Outer", testStringField("f", 1, "f"))
	outer.NestedType = []*descriptorpb.DescriptorProto{testMessage("Inner", testStringField("g", 1, "g"))}
	enum := &descriptorpb.EnumDescriptorProto{Name: proto.String("E"), Value: []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)}}}
	baseFile.MessageType = []*descriptorpb.DescriptorProto{outer}
	baseFile.EnumType = []*descriptorpb.EnumDescriptorProto{enum}
	baseFile.Service = []*descriptorpb.ServiceDescriptorProto{testService("S",
		testMethod("M", ".orkstack.v1.Req", ".orkstack.v1.Resp"))}
	baseFile.MessageType = append(baseFile.MessageType, testMessage("Req"), testMessage("Resp"))
	base := testImage(t, baseFile)
	// Removing the service, the outer message (with its nested type and
	// fields) and the enum (with its value) leaves an empty tree.
	tree := testImage(t, testFile("a.proto", "orkstack.v1"))
	rem := newRemovalSet([]protoRemoval{
		{Kind: "service", FullName: "orkstack.v1.S", UserFacing: "S", Reason: "gone"},
		{Kind: "message", FullName: "orkstack.v1.Outer", UserFacing: "Outer", Reason: "gone"},
		{Kind: "enum", FullName: "orkstack.v1.E", UserFacing: "E", Reason: "gone"},
	})
	changelog := "## [Unreleased]\n\n### Changed\n\n- **BREAKING** Removed `orkstack.v1.S`, `orkstack.v1.Outer` and `orkstack.v1.E`.\n"
	got := removalCheckForBase(protoCheckOptions{}, "v0.4.0", dist.Version{Major: 0, Minor: 4}, base, tree, treeKindsByFullName(tree), rem, changelog)
	if len(got) != 0 {
		t.Errorf("subsumption left findings: %v", got)
	}
}
