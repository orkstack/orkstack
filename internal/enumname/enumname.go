// Package enumname is the one spelling of protobuf enum values OrkStack
// shows people: the value's short name, without the enum's type prefix
// (STATUS_SUCCEEDED reads SUCCEEDED). docs/JSON.md states the dialect.
//
// The engine's JSON codec writes and reads enum values through it, and
// internal/listfilter reads filter values through it, so a value copied
// from `orkctl --json` output is exactly what a filter accepts.
package enumname

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// Short drops the enum's type prefix: STATUS_SUCCEEDED -> SUCCEEDED. A name
// the enum does not declare is returned unchanged, and so is one whose
// short spelling would itself be a declared value (it would be ambiguous).
func Short(enum protoreflect.EnumDescriptor, name string) string {
	values := enum.Values()
	if values.ByName(protoreflect.Name(name)) == nil {
		return name // an unmapped number, or already short
	}
	trimmed := strings.TrimPrefix(name, Prefix(enum))
	if trimmed == name || trimmed == "" {
		return name
	}
	if values.ByName(protoreflect.Name(trimmed)) != nil {
		return name // the short spelling is itself a declared value: ambiguous
	}
	return trimmed
}

// Of is Short for one value: orkstackv1.Status_STATUS_SUCCEEDED reads
// SUCCEEDED. A number the enum does not declare reads as its digits, as
// String gives it.
func Of(value protoreflect.Enum) string {
	enum := value.Descriptor()
	declared := enum.Values().ByNumber(value.Number())
	if declared == nil {
		return strconv.Itoa(int(value.Number()))
	}
	return Short(enum, string(declared.Name()))
}

// Candidates returns every spelling Proto tries for name, in order: the name
// as sent, the enum's prefix plus it, its ASCII upper case, the prefix plus
// that, its upper case with "-" read as "_", and the prefix plus that. A
// declared name is the first candidate, so Proto keeps it untouched.
func Candidates(enum protoreflect.EnumDescriptor, name string) []string {
	prefix := Prefix(enum)
	upper := UpperASCII(name)
	snake := strings.ReplaceAll(upper, "-", "_")
	return []string{name, prefix + name, upper, prefix + upper, snake, prefix + snake}
}

// Proto restores the enum's type prefix: SUCCEEDED -> STATUS_SUCCEEDED.
// Input is case-insensitive (ASCII letters only: every declared name is
// ASCII, and a letter such as U+017F that Unicode upper-cases to an ASCII one
// is not that letter), the prefix is optional and "-" reads as "_", so
// failed, STATUS_FAILED and parent-run all resolve. A declared name passes
// through untouched; a name that resolves to nothing is returned unchanged,
// for the caller to refuse.
func Proto(enum protoreflect.EnumDescriptor, name string) string {
	values := enum.Values()
	if values.ByName(protoreflect.Name(name)) != nil {
		return name
	}
	for _, candidate := range Candidates(enum, name) {
		if values.ByName(protoreflect.Name(candidate)) != nil {
			return candidate
		}
	}
	return name // unknown: the caller reports it
}

// IsReserved reports whether name matches one of the enum's reserved value
// names under any spelling Candidates gives that name. It is the check the
// API's JSON walk makes for an enum string Proto could not resolve, over the
// same spellings, without building candidate strings or normalising the
// input into new strings: the comparison folds ASCII case and '-' as each
// candidate spelling does.
func IsReserved(enum protoreflect.EnumDescriptor, name string) bool {
	reserved := enum.ReservedNames()
	if reserved.Len() == 0 {
		return false
	}
	for i := 0; i < reserved.Len(); i++ {
		r := string(reserved.Get(i))
		if matchesEnumSpelling(name, r) {
			return true
		}
		if trimmed, ok := trimPrefix(r, enum); ok && matchesEnumSpelling(name, trimmed) {
			return true
		}
	}
	return false
}

// matchesEnumSpelling reports whether name as sent, its ASCII upper case, or
// its ASCII upper case with "-" read as "_" equals reserved.
func matchesEnumSpelling(name, reserved string) bool {
	if name == reserved {
		return true
	}
	if len(name) != len(reserved) {
		return false
	}
	upperMatches := true
	snakeMatches := true
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != reserved[i] {
			upperMatches = false
		}
		if c == '-' {
			c = '_'
		}
		if c != reserved[i] {
			snakeMatches = false
		}
		if !upperMatches && !snakeMatches {
			return false
		}
	}
	return upperMatches || snakeMatches
}

// trimPrefix returns reserved with enum's Prefix removed, without building
// the prefix string. It mirrors Prefix: UPPER_SNAKE of the enum's name plus
// "_", with a word break at each capital that follows a non-capital and at
// the last capital of an acronym.
func trimPrefix(reserved string, enum protoreflect.EnumDescriptor) (string, bool) {
	raw := string(enum.Name())
	pos := 0
	consume := func(want rune) bool {
		if pos >= len(reserved) {
			return false
		}
		got, size := utf8.DecodeRuneInString(reserved[pos:])
		if got != want {
			return false
		}
		pos += size
		return true
	}
	var prev rune
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRuneInString(raw[i:])
		var next rune
		if i+size < len(raw) {
			next, _ = utf8.DecodeRuneInString(raw[i+size:])
		}
		if i > 0 && unicode.IsUpper(r) {
			startsWord := !unicode.IsUpper(prev)
			endsAcronym := next != 0 && unicode.IsLower(next)
			if (startsWord || endsAcronym) && !consume('_') {
				return "", false
			}
		}
		if !consume(unicode.ToUpper(r)) {
			return "", false
		}
		prev = r
		i += size
	}
	if !consume('_') {
		return "", false
	}
	return reserved[pos:], true
}

// UpperASCII upper-cases the ASCII letters of s and leaves every other byte
// as it is, which strings.ToUpper does not: it maps U+017F to S and U+0131 to
// I, and so would let a spelling no declared name has resolve to one.
func UpperASCII(s string) string {
	upper := []byte(s)
	for i, c := range upper {
		if c >= 'a' && c <= 'z' {
			upper[i] = c - 'a' + 'A'
		}
	}
	return string(upper)
}

// Prefix is the SCREAMING_SNAKE form of the enum's name plus "_", which is
// the prefix protobuf style gives every value of that enum: Status ->
// STATUS_, EventType -> EVENT_TYPE_.
func Prefix(enum protoreflect.EnumDescriptor) string {
	name := []rune(string(enum.Name()))
	var prefix strings.Builder
	for i, r := range name {
		if i > 0 && unicode.IsUpper(r) {
			startsWord := !unicode.IsUpper(name[i-1])
			endsAcronym := i+1 < len(name) && unicode.IsLower(name[i+1])
			if startsWord || endsAcronym {
				prefix.WriteRune('_')
			}
		}
		prefix.WriteRune(unicode.ToUpper(r))
	}
	prefix.WriteRune('_')
	return prefix.String()
}
