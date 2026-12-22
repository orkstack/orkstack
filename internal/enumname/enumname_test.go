package enumname_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/enumname"
)

// orkstackEnums is every enum the generated orkstack.v1 files declare,
// nested ones included.
func orkstackEnums(t testing.TB) []protoreflect.EnumDescriptor {
	t.Helper()
	_ = orkstackv1.Status_STATUS_SUCCEEDED // link the generated files into the registry
	var out []protoreflect.EnumDescriptor
	var walk func(protoreflect.MessageDescriptors)
	walk = func(messages protoreflect.MessageDescriptors) {
		for i := 0; i < messages.Len(); i++ {
			md := messages.Get(i)
			for j := 0; j < md.Enums().Len(); j++ {
				out = append(out, md.Enums().Get(j))
			}
			walk(md.Messages())
		}
	}
	protoregistry.GlobalFiles.RangeFilesByPackage("orkstack.v1", func(fd protoreflect.FileDescriptor) bool {
		for i := 0; i < fd.Enums().Len(); i++ {
			out = append(out, fd.Enums().Get(i))
		}
		walk(fd.Messages())
		return true
	})
	if len(out) < 10 {
		t.Fatalf("found %d orkstack.v1 enums; the generated files are not linked", len(out))
	}
	return out
}

func TestShortAndProto_RoundTripEveryDeclaredValue(t *testing.T) {
	for _, enum := range orkstackEnums(t) {
		values := enum.Values()
		for i := 0; i < values.Len(); i++ {
			declared := string(values.Get(i).Name())
			short := enumname.Short(enum, declared)
			for _, spelling := range []string{declared, short, strings.ToLower(short)} {
				if got := enumname.Proto(enum, spelling); got != declared {
					t.Errorf("%s: Proto(%q) = %q; want %q (Short gave %q)",
						enum.FullName(), spelling, got, declared, short)
				}
			}
		}
	}
}

func TestOf_IsShortOfTheValuesNameOrItsNumber(t *testing.T) {
	for _, enum := range orkstackEnums(t) {
		values := enum.Values()
		for i := 0; i < values.Len(); i++ {
			declared := values.Get(i)
			value := dynamicEnum{enum, declared.Number()}
			if got, want := enumname.Of(value), enumname.Short(enum, string(declared.Name())); got != want {
				t.Errorf("%s: Of(%d) = %q; want %q", enum.FullName(), declared.Number(), got, want)
			}
		}
	}
	if got := enumname.Of(orkstackv1.Status_STATUS_SUCCEEDED); got != "SUCCEEDED" {
		t.Errorf("Of(STATUS_SUCCEEDED) = %q; want SUCCEEDED", got)
	}
	if got, want := enumname.Of(orkstackv1.Status(4242)), orkstackv1.Status(4242).String(); got != want {
		t.Errorf("Of(an undeclared number) = %q; want %q, as String spells it", got, want)
	}
}

// dynamicEnum is any declared value of any enum, without its generated type.
type dynamicEnum struct {
	enum   protoreflect.EnumDescriptor
	number protoreflect.EnumNumber
}

func (e dynamicEnum) Descriptor() protoreflect.EnumDescriptor { return e.enum }
func (e dynamicEnum) Type() protoreflect.EnumType             { return nil }
func (e dynamicEnum) Number() protoreflect.EnumNumber         { return e.number }

func TestProto_ReadsDashAsUnderscore(t *testing.T) {
	origin := orkstackv1.RunOriginKind(0).Descriptor()
	status := orkstackv1.Status(0).Descriptor()
	for _, tc := range []struct {
		enum protoreflect.EnumDescriptor
		in   string
		want string
	}{
		{origin, "parent-run", "RUN_ORIGIN_KIND_PARENT_RUN"},
		{origin, "PARENT-RUN", "RUN_ORIGIN_KIND_PARENT_RUN"},
		{origin, "run-origin-kind-run-again", "RUN_ORIGIN_KIND_RUN_AGAIN"},
		{status, "failed", "STATUS_FAILED"},
		{status, "STATUS_FAILED", "STATUS_FAILED"},
		{status, "Failed", "STATUS_FAILED"},
		{status, "nope", "nope"},
	} {
		if got := enumname.Proto(tc.enum, tc.in); got != tc.want {
			t.Errorf("Proto(%s, %q) = %q; want %q", tc.enum.Name(), tc.in, got, tc.want)
		}
	}
}

// The reserved check and Proto share one set of accepted spellings: a
// reserved value's name matches under every spelling Candidates produces, and
// under no spelling it does not. Every enum with a reserved name is checked.
func TestEnumname_ProtoAndTheReservedCheckShareCandidates(t *testing.T) {
	checked := 0
	for _, enum := range orkstackEnums(t) {
		reserved := enum.ReservedNames()
		if reserved.Len() == 0 {
			continue
		}
		prefix := enumname.Prefix(enum)
		for i := 0; i < reserved.Len(); i++ {
			want := string(reserved.Get(i))
			checked++
			short := strings.TrimPrefix(want, prefix)
			variants := []string{
				want,
				short,
				strings.ToLower(want),
				strings.ToLower(short),
				strings.ReplaceAll(strings.ToLower(want), "_", "-"),
				strings.ReplaceAll(strings.ToLower(short), "_", "-"),
				strings.ReplaceAll(want, "_", "-"),
			}
			for _, variant := range variants {
				if enumname.Proto(enum, variant) != variant {
					t.Errorf("%s: Proto(%q) resolved to declared value %q; a reserved name must not",
						enum.FullName(), variant, enumname.Proto(enum, variant))
				}
				candidates := enumname.Candidates(enum, variant)
				found := false
				for _, candidate := range candidates {
					if candidate == want {
						found = true
					}
				}
				if got := enumname.IsReserved(enum, variant); got != found || !got {
					t.Errorf("%s: IsReserved(%q) = %v, but Candidates(%q) = %q matches reserved %q: %v",
						enum.FullName(), variant, got, variant, candidates, want, found)
				}
			}
			// A name no candidate of which is reserved matches nothing.
			for _, other := range []string{"", "NOT_A_RESERVED_VALUE", "x" + want + "x"} {
				has := false
				for _, candidate := range enumname.Candidates(enum, other) {
					for j := 0; j < reserved.Len(); j++ {
						if candidate == string(reserved.Get(j)) {
							has = true
						}
					}
				}
				if got := enumname.IsReserved(enum, other); got != has {
					t.Errorf("%s: IsReserved(%q) = %v; Candidates says %v", enum.FullName(), other, got, has)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no orkstack.v1 enum reserves a value name; the test checked nothing")
	}
}

func TestPrefix(t *testing.T) {
	for _, tc := range []struct {
		enum protoreflect.EnumDescriptor
		want string
	}{
		{orkstackv1.Status(0).Descriptor(), "STATUS_"},
		{orkstackv1.EventType(0).Descriptor(), "EVENT_TYPE_"},
		{orkstackv1.FilterOperator(0).Descriptor(), "FILTER_OPERATOR_"},
	} {
		if got := enumname.Prefix(tc.enum); got != tc.want {
			t.Errorf("Prefix(%s) = %q; want %q", tc.enum.Name(), got, tc.want)
		}
	}
}
