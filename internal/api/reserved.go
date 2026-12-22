package api

import (
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// Limits on a reserved refusal's text. A request key is attacker-chosen, so
// it is capped before it is quoted, and a list of reserved field numbers is
// capped and says how many it left out.
const (
	reservedNameLimit       = 200
	reservedNumberListLimit = 8
)

// reservedError is a request refused because it sends a field or enum value
// that the server's descriptor reserves. It is a distinct type so the codec
// can count it, and so UnmarshalJSONOptions returns it as itself rather than
// falling back to protojson's "invalid JSON".
type reservedError struct {
	text string
}

func (e *reservedError) Error() string { return e.text }

// quoteCapped quotes s after cutting it to reservedNameLimit bytes. strconv.Quote
// escapes every control byte, so the result holds no raw C0 or C1 byte and
// cannot begin a line with one.
func quoteCapped(s string) string {
	if len(s) > reservedNameLimit {
		s = s[:reservedNameLimit]
	}
	return strconv.Quote(s)
}

func newReservedFieldError(md protoreflect.MessageDescriptor, name string) *reservedError {
	return &reservedError{text: fmt.Sprintf(
		"the field %s was removed from %s; this release does not accept it",
		quoteCapped(name), quoteCapped(string(md.FullName())))}
}

func newReservedEnumNameError(ed protoreflect.EnumDescriptor, name string) *reservedError {
	return &reservedError{text: fmt.Sprintf(
		"the enum value %s was removed from %s; this release does not accept it",
		quoteCapped(name), quoteCapped(string(ed.FullName())))}
}

func newReservedEnumNumberError(ed protoreflect.EnumDescriptor, number protoreflect.EnumNumber) *reservedError {
	return &reservedError{text: fmt.Sprintf(
		"the enum value %d was removed from %s; this release does not accept it",
		int64(number), quoteCapped(string(ed.FullName())))}
}

// newReservedBinaryFieldsError renders the reserved field numbers an unknown
// binary block carried. numbers is at most reservedNumberListLimit long; more
// counts distinct numbers left out.
// jsonEnumNumber reads a JSON number literal exactly as protojson reads an
// enum number: a fraction or exponent is applied in decimal without float
// rounding, and only a value that is an exact int32 is accepted. It mirrors
// protojson's token.Int(32) normalization, so 5.0, 5e0 and 5E+0 reach the
// same enum number as 5, while a fractional or out-of-range spelling that
// protojson would refuse is reported as not accepted.
func jsonEnumNumber(raw string) (protoreflect.EnumNumber, bool) {
	s := raw
	if s == "" {
		return 0, false
	}
	negative := false
	if s[0] == '-' {
		negative = true
		s = s[1:]
		if s == "" {
			return 0, false
		}
	}
	var integerPart string
	switch {
	case s[0] == '0':
		s = s[1:]
	case s[0] >= '1' && s[0] <= '9':
		i := 1
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		integerPart = s[:i]
		s = s[i:]
	default:
		return 0, false
	}
	var fractionPart string
	if len(s) > 0 && s[0] == '.' {
		s = s[1:]
		i := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == 0 {
			return 0, false
		}
		fractionPart = strings.TrimRight(s[:i], "0")
		s = s[i:]
	}
	var exponentText string
	if len(s) > 0 && (s[0] == 'e' || s[0] == 'E') {
		s = s[1:]
		if s == "" {
			return 0, false
		}
		start := 0
		if s[0] == '+' || s[0] == '-' {
			start = 1
			if len(s) == 1 {
				return 0, false
			}
		}
		for i := start; i < len(s); i++ {
			if s[i] < '0' || s[i] > '9' {
				return 0, false
			}
		}
		exponentText = s
		s = ""
	}
	if s != "" {
		return 0, false
	}
	// protojson resolves an all-zero significand before it reads the
	// exponent, so 0e999999999999 is the number zero.
	if integerPart == "" && fractionPart == "" {
		return 0, true
	}
	exponent := 0
	if exponentText != "" {
		value, err := strconv.ParseInt(exponentText, 10, 32)
		if err != nil {
			return 0, false
		}
		exponent = int(value)
	}
	var digits string
	if exponent >= 0 {
		if len(fractionPart) > exponent {
			return 0, false
		}
		const maxDigits = 20
		if len(integerPart)+exponent > maxDigits {
			return 0, false
		}
		var b strings.Builder
		b.Grow(len(integerPart) + exponent)
		b.WriteString(integerPart)
		b.WriteString(fractionPart)
		for i := 0; i < exponent-len(fractionPart); i++ {
			b.WriteByte('0')
		}
		digits = b.String()
	} else {
		if fractionPart != "" {
			return 0, false
		}
		index := len(integerPart) + exponent
		if index < 0 {
			return 0, false
		}
		for i := index; i < len(integerPart); i++ {
			if integerPart[i] != '0' {
				return 0, false
			}
		}
		digits = integerPart[:index]
	}
	if negative {
		digits = "-" + digits
	}
	value, err := strconv.ParseInt(digits, 10, 32)
	if err != nil {
		return 0, false
	}
	return protoreflect.EnumNumber(value), true
}

func newReservedBinaryFieldsError(md protoreflect.MessageDescriptor, numbers []protoreflect.FieldNumber, more int) *reservedError {
	parts := make([]string, len(numbers))
	for i, n := range numbers {
		parts[i] = strconv.FormatInt(int64(n), 10)
	}
	list := strings.Join(parts, ", ")
	if more > 0 {
		list += fmt.Sprintf(" and %d more", more)
	}
	noun, verb := "field", "was"
	if len(numbers)+more != 1 {
		noun, verb = "fields", "were"
	}
	return &reservedError{text: fmt.Sprintf(
		"the %s %s %s removed from %s; this release does not accept it",
		noun, list, verb, quoteCapped(string(md.FullName())))}
}
