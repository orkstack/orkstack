package names

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// NamespacePattern is the rule for a namespace: one or more names of the
// default kind joined by '.', as `team_a.prod`. The dot only names: a
// namespace inherits nothing from the one whose name it extends, and nothing
// matches one by prefix (AGENTS.md §7). MaxBytes bounds it.
const NamespacePattern = `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`

// IsNamespace reports whether s is a namespace of at most MaxBytes bytes. It
// is NamespacePattern as a byte loop.
func IsNamespace(s string) bool {
	if s == "" || len(s) > MaxBytes {
		return false
	}
	segStart := true // the next byte begins a segment and must be a letter
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case segStart:
			if c < 'a' || c > 'z' {
				return false
			}
			segStart = false
		case c == '.':
			segStart = true
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_':
		default:
			return false
		}
	}
	return !segStart
}

// CheckNamespace reports why s is not a namespace, or nil. When replacing
// each '-' with '_' would make s valid, the message ends with that spelling;
// for any other error it adds nothing.
func CheckNamespace(s string) error {
	if IsNamespace(s) {
		return nil
	}
	if len(s) > MaxBytes {
		return fmt.Errorf("namespace of %d bytes is not a namespace (%s, at most %d bytes): %s…",
			len(s), NamespacePattern, MaxBytes, strconv.Quote(clip(s, 32)))
	}
	msg := fmt.Sprintf("namespace %s is not a namespace (%s, at most %d bytes)", strconv.Quote(clip(s, 64)), NamespacePattern, MaxBytes)
	if snake := strings.ReplaceAll(s, "-", "_"); snake != s && IsNamespace(snake) {
		return fmt.Errorf("%s: write it %s", msg, snake)
	}
	return errors.New(msg)
}

// Rule is one name rule as the UI's generator states it. Pattern is anchored
// and carries no length bound; MaxBytes is the bound; Body is Pattern without
// its anchors, for embedding in a larger expression. The patterns stay inside
// the subset RE2 and ECMAScript share: classes, `*`, groups, anchors.
type Rule struct {
	Name     string
	Pattern  string
	Body     string
	MaxBytes int
}

// NewRule builds a Rule from an anchored pattern and its byte bound, for a
// package that holds a grammar of its own (internal/authz's principal names).
func NewRule(name, pattern string, max int) Rule {
	return Rule{Name: name, Pattern: pattern, Body: strings.TrimSuffix(strings.TrimPrefix(pattern, "^"), "$"), MaxBytes: max}
}

// Rules is the one table of the rules this package holds, in a fixed order,
// which the UI's name rules are generated from.
func Rules() []Rule {
	return []Rule{
		NewRule("name", Pattern, MaxBytes),
		NewRule("namespace", NamespacePattern, MaxBytes),
		NewRule("identityName", Pattern, 63),
		NewRule("credentialName", Pattern, 63),
		NewRule("grantName", Pattern, 63),
		NewRule("signingKeyName", Pattern, 64),
		NewRule("sinkName", Pattern, 64),
		NewRule("opName", Pattern, 64),
	}
}
