package image

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"regexp"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

// The operations of the provider profile (provider-contract.md §5.2).
const (
	OpSecret     = "secret"
	OpCredential = "credential"
	OpRenew      = "renew"
	OpClose      = "close"
)

// ErrViolation is an answer that breaks the profile's rules: the image is at
// fault (provider-contract.md §6). It is the engine's ErrContractViolation,
// carried by an *provider.Error whose code is SERVICE_CONTRACT_VIOLATION
// (D5), so the engine fails the attempt at setup and calls the answer
// unusable at a refresh. Its text says which rule, and names no value.
var ErrViolation = provider.ErrContractViolation

// CodeViolation is the family's reason, carried as a violation's code.
const CodeViolation = "SERVICE_CONTRACT_VIOLATION"

// violationError is a violation of op's answer, saying which rule.
func violationError(op, format string, args ...any) error {
	return &provider.Error{Class: provider.Unavailable, Op: op, Code: CodeViolation,
		Err: fmt.Errorf("%w: %s", ErrViolation, fmt.Sprintf(format, args...))}
}

var (
	fileNameShape  = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	errorCodeShape = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
)

// maxHandleBytes bounds result.json's handle.
const maxHandleBytes = 256

// MaxHandleBytes is the longest handle an answer may name: a value longer
// than it cannot be inside one.
const MaxHandleBytes = maxHandleBytes

// resultDoc is result.json as the image writes it.
type resultDoc struct {
	SchemaVersion   int          `json:"schemaVersion"`
	Seq             int          `json:"seq"`
	OK              *bool        `json:"ok"`
	LifetimeSeconds *int64       `json:"lifetimeSeconds"`
	Reissue         bool         `json:"reissue"`
	Handle          string       `json:"handle"`
	Files           []resultFile `json:"files"`
	Error           *resultError `json:"error"`
}

type resultFile struct {
	Name   string `json:"name"`
	Secret bool   `json:"secret"`
	Plain  bool   `json:"plain"`
}

type resultError struct {
	Class string `json:"class"`
	Code  string `json:"code"`
}

// File is one file the answer lists: its real name, and what it is. The
// entry at index i is the lane's file-(i+1).
type File struct {
	Name   string
	Secret bool
	Plain  bool
}

// LaneFile is the fixed name of the answer's n-th file, from 1 (D2).
func LaneFile(n int) string { return fmt.Sprintf("file-%02d", n) }

// Result is one operation's answer, held to the profile's rules.
type Result struct {
	// Files are the files to read, in order; none when the answer is not ok.
	Files []File
	// Lifetime is a credential's reported life; zero with Unbounded is one
	// that does not expire.
	Lifetime time.Duration
	// Reissue: a renew answered that it cannot extend.
	Reissue bool
	// Handle is what an operator names to the provider to revoke what was
	// issued; never a secret, and masked before it is written anywhere.
	Handle string
	// Err is a refusal the image stated, by class and code.
	Err *provider.Error
}

// Limits is what an answer is held to besides the profile's fixed rules.
type Limits struct {
	// MaxLifetime is the provider's max_lifetime; zero is unbounded.
	MaxLifetime time.Duration
}

// ParseResult reads result.json for an operation of kind op. A violation
// wraps ErrViolation; a lifetime the provider's max_lifetime does not admit
// is the image's refusal (provider.Refused, CREDENTIAL_REFUSED), with both
// numbers.
func ParseResult(raw []byte, op string, lim Limits) (Result, error) {
	violation := func(format string, args ...any) (Result, error) {
		return Result{}, violationError(op, "result.json: "+format, args...)
	}
	if len(raw) > MaxResultBytes {
		return violation("%d bytes; at most %d", len(raw), MaxResultBytes)
	}
	var doc resultDoc
	if err := json.Unmarshal(bytes.TrimSpace(raw), &doc, json.RejectUnknownMembers(true)); err != nil {
		return violation("does not read as the profile's one JSON object")
	}
	switch {
	case doc.SchemaVersion != 1:
		return violation("schemaVersion %d; this Orker reads 1", doc.SchemaVersion)
	case doc.Seq != 1:
		return violation("seq %d; an operation's one exchange is 1", doc.Seq)
	case doc.OK == nil:
		return violation("ok is required")
	}
	if !*doc.OK {
		e := doc.Error
		switch {
		case e == nil:
			return violation("an answer that is not ok carries its error")
		case len(doc.Files) > 0 || doc.LifetimeSeconds != nil || doc.Reissue || doc.Handle != "":
			return violation("an answer that is not ok carries nothing but its error")
		case !errorCodeShape.MatchString(e.Code):
			return violation("error.code is not %s", errorCodeShape)
		}
		class, ok := map[string]provider.Class{"unavailable": provider.Unavailable, "refused": provider.Refused,
			"not_found": provider.NotFound, "invalid": provider.Invalid}[e.Class]
		if !ok {
			return violation("error.class is unavailable, refused, not_found or invalid")
		}
		return Result{Err: &provider.Error{Class: class, Op: op, Code: e.Code}}, nil
	}
	if doc.Error != nil {
		return violation("an answer that is ok carries no error")
	}
	if len(doc.Handle) > maxHandleBytes || !printableASCII(doc.Handle) {
		return violation("handle is at most %d bytes of printable ASCII", maxHandleBytes)
	}
	res := Result{Reissue: doc.Reissue, Handle: doc.Handle}
	if len(doc.Files) > MaxFiles {
		return violation("%d files; at most %d", len(doc.Files), MaxFiles)
	}
	seen := map[string]bool{}
	for i, f := range doc.Files {
		switch {
		case !fileNameShape.MatchString(f.Name):
			return violation("files[%d].name is not %s", i, fileNameShape)
		case seen[f.Name]:
			return violation("files[%d].name %q is listed twice", i, f.Name)
		case f.Secret && f.Plain:
			return violation("files[%d] is both secret and plain", i)
		}
		seen[f.Name] = true
		res.Files = append(res.Files, File(f))
	}
	switch op {
	case OpSecret:
		if len(res.Files) != 1 || res.Files[0].Name != "value" || doc.LifetimeSeconds != nil || doc.Reissue || doc.Handle != "" {
			return violation("a secret's answer is one file, named value, and nothing else")
		}
		return res, nil
	case OpClose:
		if len(res.Files) > 0 || doc.LifetimeSeconds != nil || doc.Reissue || doc.Handle != "" {
			return violation("a close's answer carries nothing")
		}
		return res, nil
	case OpRenew:
		if doc.Reissue {
			if len(res.Files) > 0 || doc.LifetimeSeconds != nil || doc.Handle != "" {
				return violation("a renew that answers reissue carries nothing else")
			}
			return res, nil
		}
	case OpCredential:
		if doc.Reissue {
			return violation("only a renew answers reissue")
		}
	default:
		return Result{}, fmt.Errorf("image: no operation %q", op)
	}
	if len(res.Files) == 0 {
		return violation("a %s's answer lists its files", op)
	}
	if doc.LifetimeSeconds == nil {
		return violation("a %s's answer says how long it lives (lifetimeSeconds)", op)
	}
	seconds := *doc.LifetimeSeconds
	refused := func(code, format string, args ...any) (Result, error) {
		return Result{Handle: doc.Handle}, &provider.Error{Class: provider.Refused, Op: op, Code: code,
			Err: fmt.Errorf("%w: %s", provider.ErrUnusableAnswer, fmt.Sprintf(format, args...))}
	}
	switch {
	case seconds < 0 || seconds > int64(provider.MaxLifetime/time.Second):
		return violation("lifetimeSeconds %d is not a lifetime", seconds)
	case seconds == 0 && lim.MaxLifetime != 0:
		return refused("LIFETIME_UNBOUNDED", "the credential does not expire; max_lifetime is %s", lim.MaxLifetime)
	case lim.MaxLifetime != 0 && time.Duration(seconds)*time.Second > lim.MaxLifetime:
		return refused("LIFETIME_OVER_MAX", "the credential lives %ds; max_lifetime is %s", seconds, lim.MaxLifetime)
	}
	res.Lifetime = time.Duration(seconds) * time.Second
	return res, nil
}

func printableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
