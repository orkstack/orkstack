// Package identity is the engine's half of task identity
// (docs/TASK_IDENTITY.md): the issuer's signing keys and the documents it
// serves, and the subject a task's token names.
package identity

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/orkstack/orkstack/pkg/names"
)

// Format is the deployment's subject format (identity.subject_format).
type Format string

const (
	// FormatOrk is the colon form, ork:namespace:<ns>:orkflow:<o>:task:<t>.
	FormatOrk Format = "ork"
	// FormatSPIFFE makes the subject a SPIFFE ID in the deployment's trust
	// domain, so a token is a JWT-SVID.
	FormatSPIFFE Format = "spiffe"
)

// ParseFormat reads identity.subject_format; empty is FormatOrk.
func ParseFormat(s string) (Format, error) {
	switch Format(s) {
	case "", FormatOrk:
		return FormatOrk, nil
	case FormatSPIFFE:
		return FormatSPIFFE, nil
	}
	return "", fmt.Errorf("subject format %q is not %q or %q", s, FormatOrk, FormatSPIFFE)
}

const (
	// MaxSubjectBytes bounds a subject in either form. An
	// Orkflow whose subject would pass it is refused when it is created.
	MaxSubjectBytes = 255
	// MaxTrustDomainBytes bounds identity.spiffe.trust_domain: what leaves room
	// for the shortest subject there is, so one that no Orkflow could use
	// refuses the boot instead of every create.
	MaxTrustDomainBytes = MaxSubjectBytes - len(spiffeScheme) - len("/ork/ns/a/orkflow/a/task/a")
	// ClaimSubject and ClaimSPIFFEID carry the form sub does not hold, on
	// every token of a deployment with a trust domain set.
	ClaimSubject  = "ork_subject"
	ClaimSPIFFEID = "ork_spiffe_id"
	maxNameBytes  = 200
	spiffeScheme  = "spiffe://"
)

// The slug rule every boundary holds a name to (AGENTS.md §7): a name holds
// no ":" and no "/", so both forms parse one way.
var (
	slugPattern        = regexp.MustCompile(names.Pattern)
	trustDomainPattern = regexp.MustCompile(`^[a-z0-9._-]+$`)
)

// Subject is what a task's token is issued for. Owner is set only for a
// shared Orkflow, the namespace that owns it; Grant only for a grant's
// login. EventSource is set, and Owner, Orkflow and Task are not, for an
// event source's instance, which is issued for its source.
type Subject struct {
	Namespace   string
	Owner       string
	Orkflow     string
	Task        string
	Grant       string
	EventSource string
	// PayloadKeys is the namespace's key user, as which the engine reaches
	// the namespace's payload key (payload-encryption.md §4): it names the
	// namespace alone.
	PayloadKeys bool
}

// subjectPart is one named part of a subject; namespace says it is held to the
// namespace rule and not the name rule, so no label text decides which.
type subjectPart struct {
	what, value string
	namespace   bool
}

func (s Subject) check() error {
	parts := []subjectPart{{"namespace", s.Namespace, true}, {"orkflow", s.Orkflow, false}, {"task", s.Task, false}}
	if s.PayloadKeys {
		if s.Owner != "" || s.Orkflow != "" || s.Task != "" || s.Grant != "" || s.EventSource != "" {
			return errors.New("the namespace's key user names the namespace alone")
		}
		parts = []subjectPart{{"namespace", s.Namespace, true}}
	}
	if s.EventSource != "" {
		if s.Owner != "" || s.Orkflow != "" || s.Task != "" {
			return errors.New("an event source's subject names no Orkflow and no task")
		}
		parts = []subjectPart{{"namespace", s.Namespace, true}, {"event source", s.EventSource, false}}
	}
	if s.Owner != "" {
		parts = append(parts, subjectPart{"owner", s.Owner, true})
	}
	if s.Grant != "" {
		parts = append(parts, subjectPart{"grant", s.Grant, false})
	}
	for _, p := range parts {
		// A namespace, and the owner namespace of a shared Orkflow, may hold
		// dots; ":" and "/" delimit the two forms, so a dot is plain text in
		// both, and a segment that starts with a letter is never "." or "..".
		if p.namespace {
			if !names.IsNamespace(p.value) {
				return fmt.Errorf("the subject's %s %q is not a namespace (%s, at most %d bytes)", p.what, p.value, names.NamespacePattern, maxNameBytes)
			}
			continue
		}
		if len(p.value) > maxNameBytes || !slugPattern.MatchString(p.value) {
			return fmt.Errorf("the subject's %s %q is not a name (%s, at most %d bytes)", p.what, p.value, names.Pattern, maxNameBytes)
		}
	}
	return nil
}

// Ork is the colon form: ork:namespace:<ns>:orkflow:<orkflow>:task:<task>,
// with :grant:<grant> for a grant's login. A shared Orkflow is
// <owner>/<name>.
func (s Subject) Ork() (string, error) {
	if err := s.check(); err != nil {
		return "", err
	}
	orkflow := s.Orkflow
	if s.Owner != "" {
		orkflow = s.Owner + "/" + s.Orkflow
	}
	out := "ork:namespace:" + s.Namespace + ":orkflow:" + orkflow + ":task:" + s.Task
	if s.EventSource != "" {
		out = "ork:namespace:" + s.Namespace + ":event-source:" + s.EventSource
	}
	if s.PayloadKeys {
		out = "ork:namespace:" + s.Namespace + ":payload-keys"
	}
	if s.Grant != "" {
		out += ":grant:" + s.Grant
	}
	return out, nil
}

// SPIFFEID is the subject as a SPIFFE ID in trustDomain:
// spiffe://<td>/ork/ns/<ns>/orkflow/<orkflow>/task/<task>[/grant/<g>], or
// .../ns/<ns>/shared/<owner>/<orkflow>/... for a shared Orkflow.
func (s Subject) SPIFFEID(trustDomain string) (string, error) {
	if err := ValidTrustDomain(trustDomain); err != nil {
		return "", err
	}
	if err := s.check(); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString(spiffeScheme + trustDomain + "/ork/ns/" + s.Namespace)
	switch {
	case s.PayloadKeys:
		b.WriteString("/payload-keys")
	case s.EventSource != "":
		b.WriteString("/event-source/" + s.EventSource)
	case s.Owner != "":
		b.WriteString("/shared/" + s.Owner + "/" + s.Orkflow + "/task/" + s.Task)
	default:
		b.WriteString("/orkflow/" + s.Orkflow + "/task/" + s.Task)
	}
	if s.Grant != "" {
		b.WriteString("/grant/" + s.Grant)
	}
	return b.String(), nil
}

// ParseSPIFFEID reads a SPIFFE ID SPIFFEID wrote back into its subject and
// trust domain.
func ParseSPIFFEID(id string) (Subject, string, error) {
	rest, ok := strings.CutPrefix(id, spiffeScheme)
	if !ok {
		return Subject{}, "", errors.New("not a spiffe:// ID")
	}
	domain, path, ok := strings.Cut(rest, "/")
	if !ok {
		return Subject{}, "", errors.New("a SPIFFE ID with no path")
	}
	if err := ValidTrustDomain(domain); err != nil {
		return Subject{}, "", err
	}
	seg := strings.Split(path, "/")
	for _, part := range seg {
		if part == "" {
			// An empty owner or grant would read as an ID without one.
			return Subject{}, "", fmt.Errorf("%q has an empty path segment", id)
		}
	}
	var s Subject
	switch {
	case len(seg) >= 7 && seg[0] == "ork" && seg[1] == "ns" && seg[3] == "orkflow" && seg[5] == "task":
		s, seg = Subject{Namespace: seg[2], Orkflow: seg[4], Task: seg[6]}, seg[7:]
	case len(seg) >= 8 && seg[0] == "ork" && seg[1] == "ns" && seg[3] == "shared" && seg[6] == "task":
		s, seg = Subject{Namespace: seg[2], Owner: seg[4], Orkflow: seg[5], Task: seg[7]}, seg[8:]
	case len(seg) == 4 && seg[0] == "ork" && seg[1] == "ns" && seg[3] == "payload-keys":
		s, seg = Subject{Namespace: seg[2], PayloadKeys: true}, seg[4:]
	case len(seg) >= 5 && seg[0] == "ork" && seg[1] == "ns" && seg[3] == "event-source":
		s, seg = Subject{Namespace: seg[2], EventSource: seg[4]}, seg[5:]
	default:
		return Subject{}, "", fmt.Errorf("%q is not an OrkStack task's SPIFFE ID", id)
	}
	switch {
	case len(seg) == 2 && seg[0] == "grant":
		s.Grant = seg[1]
	case len(seg) != 0:
		return Subject{}, "", fmt.Errorf("%q is not an OrkStack task's SPIFFE ID", id)
	}
	if err := s.check(); err != nil {
		return Subject{}, "", err
	}
	return s, domain, nil
}

// ValidTrustDomain holds identity.spiffe.trust_domain to its rule:
// lowercase letters, digits, ".", "-" and "_", 1 to MaxTrustDomainBytes, with
// no scheme, port or path.
func ValidTrustDomain(domain string) error {
	if domain == "" || len(domain) > MaxTrustDomainBytes || !trustDomainPattern.MatchString(domain) {
		return fmt.Errorf("trust domain %q is not 1 to %d bytes of lowercase letters, digits, \".\", \"-\" and \"_\"", domain, MaxTrustDomainBytes)
	}
	return nil
}

// errSubjectTooLong is a subject that does not fit, as against one that is no
// subject.
var errSubjectTooLong = errors.New("too long")

// Fits says whether the subject fits MaxSubjectBytes in the form format
// chooses and, when a trust domain is set, in the other form as well, so
// that a later change of format refuses no Orkflow that exists.
func (s Subject) Fits(format Format, trustDomain string) error {
	if format == FormatSPIFFE && trustDomain == "" {
		return errors.New("the spiffe subject format needs a trust domain")
	}
	ork, err := s.Ork()
	if err != nil {
		return err
	}
	if len(ork) > MaxSubjectBytes {
		return fmt.Errorf("%w: the subject %q is %d bytes; at most %d", errSubjectTooLong, ork, len(ork), MaxSubjectBytes)
	}
	if trustDomain == "" {
		return nil
	}
	id, err := s.SPIFFEID(trustDomain)
	if err != nil {
		return err
	}
	if len(id) > MaxSubjectBytes {
		return fmt.Errorf("%w: the SPIFFE subject %q is %d bytes; at most %d", errSubjectTooLong, id, len(id), MaxSubjectBytes)
	}
	return nil
}

// Claims answers sub in the chosen format and, with a trust domain set, the
// claim that carries the other form and its value. With none set,
// otherClaim is empty.
func (s Subject) Claims(format Format, trustDomain string) (sub, otherClaim, otherValue string, err error) {
	ork, err := s.Ork()
	if err != nil {
		return "", "", "", err
	}
	if trustDomain == "" {
		if format == FormatSPIFFE {
			return "", "", "", errors.New("the spiffe subject format needs a trust domain")
		}
		return ork, "", "", nil
	}
	id, err := s.SPIFFEID(trustDomain)
	if err != nil {
		return "", "", "", err
	}
	if format == FormatSPIFFE {
		return id, ClaimSubject, ork, nil
	}
	return ork, ClaimSPIFFEID, id, nil
}
