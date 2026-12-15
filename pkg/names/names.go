// Package names holds OrkStack's one rule for a name a person writes:
// lowercase snake_case, starting with a letter (AGENTS.md §7).
//
// Namespaces, Orkflow names, task ids, inputs, pools, pins, profiles, grants,
// roles, bindings, schedules, triggers, webhooks and event sources all follow
// it, each at the boundary that reads it, so that `{{ .tasks.<id> }}` and
// `{{ .inputs.<name> }}` work for every valid name and no two boundaries can
// answer differently for the same value. A kind with a shorter bound (an
// identity name, a signing key) uses IsN or CheckN with its own bound.
//
// Names with a grammar of their own are not held here: provider names (a URI
// scheme), issuer and service-account names (part of a principal), telemetry
// attribute keys, and the ids OrkStack mints.
//
// The package is a leaf, importing only the standard library, so every public
// package (pkg/artifacts, pkg/webhooks, pkg/triggers, pkg/eventsources) can
// share it.
package names

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Pattern is the rule as a regular expression, for a schema or a message that
// states it. MaxBytes bounds it.
const Pattern = `^[a-z][a-z0-9_]*$`

// MaxBytes is the longest name of the default kind. A name is a path
// component of an object key and part of a channel name, both bounded at 200.
const MaxBytes = 200

// Is reports whether s is a name of at most MaxBytes bytes.
func Is(s string) bool { return IsN(s, MaxBytes) }

// IsN reports whether s is a name of at most max bytes.
func IsN(s string, max int) bool {
	if s == "" || len(s) > max {
		return false
	}
	if c := s[0]; c < 'a' || c > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// Check reports why s is not a name of the named kind, or nil.
func Check(kind, s string) error { return CheckN(kind, s, MaxBytes) }

// CheckN reports why s is not a name of the named kind of at most max bytes,
// or nil. When replacing each '-' with '_' would make s valid, the message
// ends with that spelling, so the person who wrote it can copy it.
func CheckN(kind, s string, max int) error {
	if IsN(s, max) {
		return nil
	}
	if len(s) > max {
		return fmt.Errorf("%s of %d bytes is not a name (%s, at most %d bytes): %s…",
			kind, len(s), Pattern, max, strconv.Quote(clip(s, 32)))
	}
	msg := fmt.Sprintf("%s %s is not a name (%s, at most %d bytes)", kind, strconv.Quote(clip(s, 64)), Pattern, max)
	if snake := strings.ReplaceAll(s, "-", "_"); snake != s && IsN(snake, max) {
		return fmt.Errorf("%s: write it %s", msg, snake)
	}
	return errors.New(msg)
}

// PatternN is the rule as a regular expression bounded at max bytes, for a
// schema that states the bound in the pattern.
func PatternN(max int) string {
	if max <= 0 {
		return `^[^\s\S]$` // no name is at most 0 bytes
	}
	if max == 1 {
		return `^[a-z]$`
	}
	return fmt.Sprintf(`^[a-z][a-z0-9_]{0,%d}$`, max-1)
}

// clip cuts s to at most n bytes for a message.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// SessionCreationSuffix is the suffix the Temporal SDK appends to a channel to
// name the channel a pin's session is created on (go.temporal.io/sdk
// internal/session.go, getCreationTaskqueue; the SDK does not export it). A
// pool may not end in it: its channel would be another pool's pin-creation
// channel, and a channel read back would name the wrong pool.
const SessionCreationSuffix = "__internal_session_creation"

// CheckPool reports why s is not a pool's name, or nil: the name rule, with the
// snake spelling offered for a hyphen, and the one spelling the rule admits
// that routing cannot, a pool ending in SessionCreationSuffix. Every boundary
// that stores or reads a pool holds it to this one function.
func CheckPool(s string) error {
	if err := Check("pool", s); err != nil {
		// Offer the snake spelling only when it is itself a pool.
		if snake := strings.ReplaceAll(s, "-", "_"); snake != s && strings.HasSuffix(snake, SessionCreationSuffix) {
			return errors.New(strings.TrimSuffix(err.Error(), ": write it "+snake))
		}
		return err
	}
	if strings.HasSuffix(s, SessionCreationSuffix) {
		return fmt.Errorf("pool %s ends in %s, which OrkStack reserves", strconv.Quote(clip(s, 64)), strconv.Quote(SessionCreationSuffix))
	}
	return nil
}
