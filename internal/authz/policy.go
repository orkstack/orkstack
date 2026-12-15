package authz

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/pkg/names"
)

// The access document's bounds (docs/ACCESS.md, "The access document").
const (
	MaxCustomRoles         = 256
	MaxBindings            = 4096
	MaxSubjectsPerBinding  = 64
	MaxServiceAccounts     = 256
	MaxServiceAccountKeys  = 4
	MaxAccessDocumentBytes = 4 << 20
	// MaxSubjectBytes bounds one subject string, and MaxPrincipalIDBytes a
	// disabled principal's id, as authn bounds an id.
	MaxSubjectBytes     = 1024
	MaxPrincipalIDBytes = 256
	// maxIssuerNameBytes is a trusted issuer's name's bound (auth.issuers).
	maxIssuerNameBytes = 32
)

// AccessSchemaVersion is the only access document format this build reads or
// writes.
const AccessSchemaVersion = 1

// BreakGlassAccount is the service account name a break-glass assertion
// authenticates as; it is reserved, so no stored account takes it.
const BreakGlassAccount = "break-glass"

// ErrInvalidDocument wraps every refusal of an access document.
var ErrInvalidDocument = errors.New("invalid access document")

// ErrFactUnreadable is a fact Validate needs (whether a namespace exists)
// that could not be read now: the document is not judged, and the caller
// answers unavailable, never invalid.
var ErrFactUnreadable = errors.New("a fact the access document is validated against could not be read")

// Subject is the verified caller a decision is about, as authentication
// found it.
type Subject struct {
	ID     string
	Kind   string // "user" or "service"
	Issuer string // the trusted issuer's name, "serviceaccount", "cert" or "config"
	Groups []string
	Claims map[string]string
	// AttestedSub is the sub of a principal verified through an attesting
	// issuer, whose id carries its pod's uid too (service:<issuer>:<sub>#<uid>);
	// a claims: binding's sub= reads it. Empty for every other principal,
	// whose sub is its id's (e63-design.md §3.3).
	AttestedSub string
	// Attestor is the attestor whose own token the caller's credential was
	// (kubernetes or spiffe), empty for every other caller; OrkerID the one
	// Orker its credential names. Both come from the verified credential,
	// never from the request (e63-design.md §4.2, §3.3).
	Attestor string
	OrkerID  string
	// TokenIssuer, TokenAudience, TokenPodNamespace and TokenLife are what an
	// attested caller's token held (its iss, its one audience, a pod's
	// namespace, exp − iat), which the mode record's subjects are compared
	// with (e63-design.md §5); zero for every other caller.
	TokenIssuer, TokenAudience, TokenPodNamespace string
	TokenLife                                     time.Duration
	// FromID is a subject built from a principal id alone (SubjectFromID),
	// with no credential: whether it is attested is unknown.
	FromID bool
}

// Resource is what a request acts on, as narrow as the request names it. An
// empty Namespace and Pool is the deployment. NamespaceID and OrkflowID are
// the immutable ids of the incarnation the request reads, when it knows
// them; a binding pinned to another incarnation does not cover it.
type Resource struct {
	Namespace   string
	Orkflow     string
	Pool        string
	NamespaceID string
	OrkflowID   string
}

// Kind is the resource's scope kind.
func (r Resource) Kind() ScopeKind {
	switch {
	case r.Pool != "":
		return ScopePool
	case r.Namespace == "":
		return ScopeDeployment
	case r.Orkflow == "":
		return ScopeNamespace
	}
	return ScopeOrkflow
}

// String renders the resource as a scope: deployment, namespace:<ns>,
// orkflow:<ns>/<name> or pool:<pool>.
func (r Resource) String() string {
	switch r.Kind() {
	case ScopePool:
		return "pool:" + r.Pool
	case ScopeDeployment:
		return "deployment"
	case ScopeNamespace:
		return "namespace:" + r.Namespace
	}
	return "orkflow:" + r.Namespace + "/" + r.Orkflow
}

// Scope is a binding's scope.
type Scope struct {
	Kind      ScopeKind
	Namespace string
	Orkflow   string
	Pool      string
}

// ParseScope reads `deployment`, `namespace:<ns>`, `orkflow:<ns>/<name>` or
// `pool:<pool>`. Names are validated, never sanitized.
func ParseScope(s string) (Scope, error) {
	switch {
	case s == "deployment":
		return Scope{Kind: ScopeDeployment}, nil
	case strings.HasPrefix(s, "namespace:"):
		ns := strings.TrimPrefix(s, "namespace:")
		if err := dsl.ValidNamespace(ns); err != nil {
			return Scope{}, fmt.Errorf("scope %q: %w", s, err)
		}
		return Scope{Kind: ScopeNamespace, Namespace: ns}, nil
	case strings.HasPrefix(s, "orkflow:"):
		ns, name, ok := strings.Cut(strings.TrimPrefix(s, "orkflow:"), "/")
		if !ok {
			return Scope{}, fmt.Errorf("scope %q: an Orkflow scope is orkflow:<namespace>/<name>", s)
		}
		if err := dsl.ValidNamespace(ns); err != nil {
			return Scope{}, fmt.Errorf("scope %q: %w", s, err)
		}
		if err := dsl.ValidSlug("orkflow name", name); err != nil {
			return Scope{}, fmt.Errorf("scope %q: %w", s, err)
		}
		return Scope{Kind: ScopeOrkflow, Namespace: ns, Orkflow: name}, nil
	case strings.HasPrefix(s, "pool:"):
		pool := strings.TrimPrefix(s, "pool:")
		if err := names.CheckPool(pool); err != nil {
			return Scope{}, fmt.Errorf("scope %q: %w", s, err)
		}
		return Scope{Kind: ScopePool, Pool: pool}, nil
	}
	return Scope{}, fmt.Errorf("scope %q is not deployment, namespace:<ns>, orkflow:<ns>/<name> or pool:<pool>", s)
}

func (s Scope) String() string {
	switch s.Kind {
	case ScopeDeployment:
		return "deployment"
	case ScopeNamespace:
		return "namespace:" + s.Namespace
	case ScopeOrkflow:
		return "orkflow:" + s.Namespace + "/" + s.Orkflow
	case ScopePool:
		return "pool:" + s.Pool
	}
	return ""
}

// covers reports whether the scope covers the resource by name.
func (s Scope) covers(r Resource) bool {
	switch s.Kind {
	case ScopeDeployment:
		return true
	case ScopeNamespace:
		return r.Pool == "" && r.Namespace == s.Namespace
	case ScopeOrkflow:
		return r.Pool == "" && r.Namespace == s.Namespace && r.Orkflow == s.Orkflow
	case ScopePool:
		return r.Pool == s.Pool
	}
	return false
}

// The subject kinds, a closed set.
const (
	subjectUser           = "user"
	subjectGroup          = "group"
	subjectClaims         = "claims"
	subjectServiceAccount = "serviceaccount"
	subjectCert           = "cert"
)

// pattern is a literal, or a prefix when it ended in one `*`.
type pattern struct {
	value  string
	prefix bool
}

func parsePattern(what, v string) (pattern, error) {
	if v == "" {
		return pattern{}, fmt.Errorf("%s is empty", what)
	}
	if v == "*" {
		return pattern{}, fmt.Errorf("%s is only `*`, which would match anything", what)
	}
	if i := strings.IndexByte(v, '*'); i >= 0 && i != len(v)-1 {
		return pattern{}, fmt.Errorf("%s %q holds a `*` that is not its last character", what, v)
	}
	if strings.HasSuffix(v, "*") {
		return pattern{value: strings.TrimSuffix(v, "*"), prefix: true}, nil
	}
	return pattern{value: v}, nil
}

func (p pattern) matches(s string) bool {
	if p.prefix {
		return strings.HasPrefix(s, p.value)
	}
	return s == p.value
}

// Selector is one parsed subject of a binding.
type Selector struct {
	raw    string
	kind   string
	issuer string
	value  pattern
	claims []claimSelector
}

type claimSelector struct {
	name  string
	value pattern
}

// String is the subject as written.
func (s Selector) String() string { return s.raw }

// ClaimsOf reports a claims: subject's issuer; ok is false for any other kind.
func (s Selector) ClaimsOf() (issuer string, ok bool) {
	return s.issuer, s.kind == subjectClaims
}

// ClaimPattern is the selector a claims: subject holds for claim name: its
// literal part and whether it ends in `*`; ok is false when it selects on
// no such claim.
func (s Selector) ClaimPattern(name string) (literal string, prefix, ok bool) {
	for _, c := range s.claims {
		if c.name == name {
			return c.value.value, c.value.prefix, true
		}
	}
	return "", false, false
}

// ParseSubject reads one subject: `user:<issuer>:<name>`,
// `group:<issuer>:<group>`, `claims:<issuer>:<k>=<v>,…`,
// `serviceaccount:<name>` or `cert:<name>`. A value is literal, or ends in
// one `*` that matches any remainder; a value of only `*`, or a `*` anywhere
// but the end, is refused, and so is a `claims:` subject with no selector.
func ParseSubject(s string) (Selector, error) { return parseSubject(s, false) }

// ParseAttestedSubject is ParseSubject for configuration's attested: spiffe
// entry of auth.orkers alone, which may select on wildcards only: a pool of
// per-pod SPIFFE IDs is bound by its path (e63-design.md §4.1). The caller
// holds the literal part under the issuer's spiffe_id_prefix, at a path
// boundary (authn.CompileAttested); no binding of the access document is
// ever parsed so.
func ParseAttestedSubject(s string) (Selector, error) { return parseSubject(s, true) }

func parseSubject(s string, wildcardsOnly bool) (Selector, error) {
	if len(s) > MaxSubjectBytes {
		return Selector{}, fmt.Errorf("subject is %d bytes, more than %d", len(s), MaxSubjectBytes)
	}
	if !printable(s) {
		return Selector{}, fmt.Errorf("subject %q holds a control character or invalid UTF-8", s)
	}
	kind, rest, ok := strings.Cut(s, ":")
	if !ok {
		return Selector{}, fmt.Errorf("subject %q has no kind (user, group, claims, serviceaccount or cert)", s)
	}
	sel := Selector{raw: s, kind: kind}
	switch kind {
	case subjectUser, subjectGroup, subjectClaims:
		issuer, value, ok := strings.Cut(rest, ":")
		if !ok {
			return Selector{}, fmt.Errorf("subject %q: a %s subject is %s:<issuer>:<value>", s, kind, kind)
		}
		if err := validIssuerName(issuer); err != nil {
			return Selector{}, fmt.Errorf("subject %q: %w", s, err)
		}
		sel.issuer = issuer
		if kind != subjectClaims {
			p, err := parsePattern("its value", value)
			if err != nil {
				return Selector{}, fmt.Errorf("subject %q: %w", s, err)
			}
			sel.value = p
			return sel, nil
		}
		if value == "" {
			return Selector{}, fmt.Errorf("subject %q selects on no claim: it would match every token of %s", s, issuer)
		}
		seen := map[string]bool{}
		for part := range strings.SplitSeq(value, ",") {
			name, v, ok := strings.Cut(part, "=")
			if !ok || name == "" {
				return Selector{}, fmt.Errorf("subject %q: each selector is <claim>=<value>", s)
			}
			if seen[name] {
				return Selector{}, fmt.Errorf("subject %q selects on claim %q twice", s, name)
			}
			seen[name] = true
			p, err := parsePattern("claim "+name, v)
			if err != nil {
				return Selector{}, fmt.Errorf("subject %q: %w", s, err)
			}
			sel.claims = append(sel.claims, claimSelector{name: name, value: p})
		}
		if !wildcardsOnly && !slices.ContainsFunc(sel.claims, func(c claimSelector) bool { return !c.value.prefix }) {
			return Selector{}, fmt.Errorf("subject %q: every selector is a wildcard; at least one must be literal", s)
		}
		return sel, nil
	case subjectServiceAccount, subjectCert:
		p, err := parsePattern("its name", rest)
		if err != nil {
			return Selector{}, fmt.Errorf("subject %q: %w", s, err)
		}
		sel.value = p
		return sel, nil
	}
	return Selector{}, fmt.Errorf("subject %q: kind %q is not user, group, claims, serviceaccount or cert", s, kind)
}

// Matches reports whether the subject selects the caller.
func (s Selector) Matches(sub *Subject) bool {
	if sub == nil {
		return false
	}
	switch s.kind {
	case subjectUser:
		prefix := "user:" + s.issuer + ":"
		return sub.Kind == "user" && sub.Issuer == s.issuer && strings.HasPrefix(sub.ID, prefix) &&
			s.value.matches(strings.TrimPrefix(sub.ID, prefix))
	case subjectGroup:
		return sub.Kind == "user" && sub.Issuer == s.issuer && slices.ContainsFunc(sub.Groups, s.value.matches)
	case subjectClaims:
		if sub.Kind != "service" || sub.Issuer != s.issuer {
			return false
		}
		for _, c := range s.claims {
			v, ok := claimValue(sub, c.name)
			if !ok || !c.value.matches(v) {
				return false
			}
		}
		return true
	case subjectServiceAccount:
		return strings.HasPrefix(sub.ID, "serviceaccount:") && s.value.matches(strings.TrimPrefix(sub.ID, "serviceaccount:"))
	case subjectCert:
		return strings.HasPrefix(sub.ID, "cert:") && s.value.matches(strings.TrimPrefix(sub.ID, "cert:"))
	}
	return false
}

// claimValue is one of a service principal's kept claims; `sub` is the one
// its id is made of (service:<issuer>:<sub>).
func claimValue(sub *Subject, name string) (string, bool) {
	if name == "sub" {
		if sub.AttestedSub != "" {
			return sub.AttestedSub, true
		}
		prefix := "service:" + sub.Issuer + ":"
		if strings.HasPrefix(sub.ID, prefix) {
			return strings.TrimPrefix(sub.ID, prefix), true
		}
		return "", false
	}
	v, ok := sub.Claims[name]
	return v, ok
}

// namesOnly reports a literal selector that names exactly the principal id:
// a binding of the principal itself, not of a group, a claim or a prefix.
func (s Selector) namesOnly(id string) bool {
	if s.value.prefix {
		return false
	}
	switch s.kind {
	case subjectUser:
		return id == "user:"+s.issuer+":"+s.value.value
	case subjectServiceAccount:
		return id == "serviceaccount:"+s.value.value
	case subjectCert:
		return id == "cert:"+s.value.value
	}
	return false
}

// ClaimsReliedOn are the claims a `claims:` subject selects on, for an
// explanation; empty for another kind.
func (s Selector) ClaimsReliedOn() []string {
	out := make([]string, 0, len(s.claims))
	for _, c := range s.claims {
		out = append(out, c.name)
	}
	return out
}

func validIssuerName(name string) error { return ValidIssuerName(name) }

func printable(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// Binding is a compiled binding: the document's, or one configuration
// makes (auth.admins).
type Binding struct {
	Name        string
	Role        string
	Scope       Scope
	ScopeID     string
	Subjects    []Selector
	OrkerIDsAny bool
	// Rule is what a decision this binding admits records:
	// "binding:<name>", or "config:admins" for configuration's.
	Rule string
	// FromConfiguration is true for a binding configuration makes.
	FromConfiguration bool
	// Attested is the attestor an auth.orkers entry requires of its
	// subject's credential (attested:), empty for every other binding; shown
	// on the Access page, never stored.
	Attested string
	// attestation is the rung of auth.orker_attestation configuration
	// compiled an auth.orkers binding under; the policy reads it from its
	// attested bindings.
	attestation AttestationMode
}

// ConfigAdminsRule is the rule a decision admitted by auth.admins records.
const ConfigAdminsRule = "config:admins"

// BreakGlassRule is the rule a decision admitted by break-glass records.
const BreakGlassRule = "config:break-glass"

// Policy is the compiled access document a decision is made against, with
// the bindings configuration adds. It is immutable once compiled.
type Policy struct {
	// Revision is the document's revision; 0 for a deployment that never
	// wrote one.
	Revision int64
	// ReadAt is when the read of the document this was compiled from was
	// sent: how old a decision's document was.
	ReadAt time.Time

	roles      map[string]map[Permission]bool
	bindings   []Binding
	configured []Binding
	disabled   map[string]bool
	accounts   map[string]ServiceAccount
	// configOnly is a policy past its document's stale limit: only the
	// principals configuration names are served, catalog.read included.
	configOnly bool
	// failClosed is a policy whose stored document could not be read at all:
	// nobody can be said not to be disabled, so every principal but a
	// configured admin is. See Restricted.
	failClosed bool
	// attestation is auth.orker_attestation, read from configuration's
	// attested bindings: off when there are none.
	attestation AttestationMode
}

// allBindings yields the document's bindings and then configuration's,
// without copying them: a decision walks them on every request.
func (p *Policy) allBindings(yield func(Binding) bool) {
	for _, b := range p.bindings {
		if !yield(b) {
			return
		}
	}
	for _, b := range p.configured {
		if !yield(b) {
			return
		}
	}
}

// Bindings lists the document's bindings and then configuration's.
func (p *Policy) Bindings() []Binding {
	out := slices.Clone(p.bindings)
	return append(out, p.configured...)
}

// ConfigurationOnly is the policy with the document's grants removed: what
// still authorizes once the document is past its stale limit. The
// document's `disabled` list is kept, so a principal disabled there stays
// disabled whatever configuration grants it.
func (p *Policy) ConfigurationOnly() *Policy {
	return &Policy{Revision: p.Revision, ReadAt: p.ReadAt, roles: map[string]map[Permission]bool{},
		configured: slices.Clone(p.configured), disabled: p.disabled, configOnly: true, failClosed: p.failClosed,
		attestation: p.attestation}
}

// Restricted is the policy with more principals disabled than its document
// says, for a stored document this release cannot compile (an earlier
// release's names, say). extraDisabled are the ids that document's
// `disabled` list holds, read without compiling it: they are ids, not role
// or scope names, so they stay true whatever else is wrong with it. With
// failClosed the document could not be read at all, so nobody can be said
// not to be in its list: every principal but a configured admin
// (auth.admins, break-glass) is then disabled. That is the narrowest
// refusal that cannot be bypassed: configuration's administrators keep
// reading and administering everything else. Replacing the stored document
// is a write the API still refuses while the head cannot be used; that way
// back is not decided yet.
func (p *Policy) Restricted(extraDisabled []string, failClosed bool) *Policy {
	out := *p
	out.disabled = make(map[string]bool, len(p.disabled)+len(extraDisabled))
	for id := range p.disabled {
		out.disabled[id] = true
	}
	for _, id := range extraDisabled {
		if id != "" {
			out.disabled[id] = true
		}
	}
	out.failClosed = p.failClosed || failClosed
	return &out
}

// FailClosed reports a policy whose stored document could not be read.
func (p *Policy) FailClosed() bool { return p.failClosed }

// Disabled reports whether id is under `disabled`.
func (p *Policy) Disabled(id string) bool {
	return p.disabled[id] || (p.failClosed && !p.configuredAdminID(id))
}

// configuredAdminID is configuredAdmin for a caller known by its id alone
// (a sign-in, a recorded binder): the user and service account selectors
// of auth.admins match from the id; a group or claims selector cannot, so
// such an admin is refused by id while the document cannot be read.
func (p *Policy) configuredAdminID(id string) bool {
	sub := &Subject{ID: id}
	if parts := strings.SplitN(id, ":", 3); len(parts) == 3 && parts[0] == "user" {
		sub.Kind, sub.Issuer = "user", parts[1]
	}
	return p.configuredAdmin(sub)
}

// DisabledOrkerPrefix begins a disabled entry that names an Orker id rather
// than a principal: orker:<id> refuses every principal whose credential
// names that Orker (e63-design.md §3.3). No principal kind has this prefix.
const DisabledOrkerPrefix = "orker:"

// DisabledSubject reports whether a disabled entry names sub by any of its
// keys (e63-design.md §3.3): its id; for an attested principal, its
// account's id, its id without the pod's uid, so one entry disables every
// pod of an account; and, for a principal whose credential names an Orker,
// orker:<its Orker id>, which reaches a static Orker too.
func (p *Policy) DisabledSubject(sub *Subject) bool {
	if sub == nil {
		return false
	}
	if p.disabled[sub.ID] {
		return true
	}
	if p.failClosed && !p.configuredAdmin(sub) {
		return true
	}
	if sub.Attestor != "" {
		if account, _, ok := strings.Cut(sub.ID, "#"); ok && p.disabled[account] {
			return true
		}
	}
	return sub.OrkerID != "" && p.disabled[DisabledOrkerPrefix+sub.OrkerID] && !p.configuredAdmin(sub)
}

// configuredAdmin reports a principal a binding of configuration makes
// admin (auth.admins): orker:<id> never disables it, so an Orker id its
// credential names cannot lock out the way back (security review M2).
func (p *Policy) configuredAdmin(sub *Subject) bool {
	for _, b := range p.configured {
		if b.Role != RoleAdmin {
			continue
		}
		for _, sel := range b.Subjects {
			if sel.Matches(sub) {
				return true
			}
		}
	}
	return false
}

// isOrkerPermission reports one of the four permissions only an Orker
// holds, which an attested pool's rule decides.
func isOrkerPermission(perm Permission) bool { return slices.Contains(orkerPermissions, perm) }

// IsOrkerPermission reports one of the four permissions only an Orker holds
// (identity.token.mint, task.result.commit, payload.key.use,
// eventsource.host), which an attested pool's rule governs.
func IsOrkerPermission(perm Permission) bool { return isOrkerPermission(perm) }

// attestedAt reports whether an auth.orkers entry that says attested: names
// r's pool, compared as a binding's scope covers it.
func (p *Policy) attestedAt(r Resource) bool {
	if r.Pool == "" {
		return false
	}
	for _, b := range p.configured {
		if b.Attested != "" && b.Scope.Kind == ScopePool && b.Scope.covers(r) {
			return true
		}
	}
	return false
}

// attestationRefuses is e63-design.md §4.2's rule for one binding: at an
// attested pool, one of the four Orker-only permissions is granted by b only
// to a caller attested by the kind b's attested: entry names. It says what
// the rule decides, whatever the rung: grants applies it under enforce, and
// OrkerUnattested reports it under observe.
func (p *Policy) attestationRefuses(b Binding, perm Permission, r Resource, sub *Subject) bool {
	if !isOrkerPermission(perm) || !p.attestedAt(r) {
		return false
	}
	return sub == nil || sub.Attestor == "" || b.Attested != sub.Attestor
}

// OrkerUnattested reports whether sub is granted perm at r only because the
// rule of an attested pool is not enforced: some binding grants it, and none
// would under enforce. It feeds the observe rung's count and ExplainAccess.
func (p *Policy) OrkerUnattested(sub *Subject, perm Permission, r Resource) bool {
	if p == nil || sub == nil || !isOrkerPermission(perm) || !p.attestedAt(r) {
		return false
	}
	granted, attested := false, false
	for b := range p.allBindings {
		if _, ok := p.grantsBy(b, perm, r, sub); !ok {
			continue
		}
		granted = true
		if !p.attestationRefuses(b, perm, r, sub) {
			attested = true
		}
	}
	return granted && !attested
}

// RolePermissions is a role's permissions, built-in or custom. The map is
// the policy's own: callers only read it.
func (p *Policy) RolePermissions(name string) (map[Permission]bool, bool) {
	if perms, ok := builtInRoles[name]; ok {
		return perms, true
	}
	perms, ok := p.roles[name]
	return perms, ok
}

// bindingGrants reports whether b's role holds perm as b binds it: every
// decision about a binding asks here, so a rule about a binding cannot differ
// between them. A binding that accepts any Orker id hosts no event source:
// which Orker holds an instance must be its credential's to say.
func (p *Policy) bindingGrants(b Binding, perm Permission) bool {
	return !sharedCredentialLacks(b, perm) && p.roleGrants(b, perm)
}

// sharedCredentialLacks reports whether b is for a credential that names no
// Orker, and perm is one only a named Orker's holds.
func sharedCredentialLacks(b Binding, perm Permission) bool {
	return perm == PermEventSourceHost && b.OrkerIDsAny
}

// roleGrants reports whether b's role holds perm at b's kind of scope.
func (p *Policy) roleGrants(b Binding, perm Permission) bool {
	perms, ok := p.RolePermissions(b.Role)
	return ok && perms[perm] && grantableAt(perm, b.Scope.Kind)
}

// Configuration is what configuration contributes to every policy.
type Configuration struct {
	// Admins are auth.admins: subjects that hold admin at the deployment.
	Admins []string
	// BreakGlass is true when auth.break_glass_key_file is set: the
	// break-glass principal then holds admin at the deployment.
	BreakGlass bool
	// Orkers are auth.orkers: subjects that hold the orker role at a pool.
	Orkers []OrkerEntry
	// OrkerAttestation is auth.orker_attestation: whether an attested:
	// entry's pool refuses its Orker-only permissions to a caller that is
	// not attested by that entry's kind (enforce), only says so (observe),
	// or neither (off, the default).
	OrkerAttestation AttestationMode
}

// AttestationMode is auth.orker_attestation's rung (e63-design.md §5).
type AttestationMode string

// The rungs of auth.orker_attestation.
const (
	AttestationOff     AttestationMode = "off"
	AttestationObserve AttestationMode = "observe"
	AttestationEnforce AttestationMode = "enforce"
)

// OrkerEntry is one auth.orkers entry: a subject bound to the orker role at
// a pool by configuration, optionally for any Orker id the request's attempt
// names (orker_ids: any).
type OrkerEntry struct {
	Subject     string
	Pool        string
	OrkerIDsAny bool
	// Attested is the attestor (kubernetes or spiffe) the subject must come
	// from, or empty (e63-design.md §4.1).
	Attested string
}

// attestedSPIFFE is the attested: kind whose entry may bind by a
// wildcard-only subject (ParseAttestedSubject).
const attestedSPIFFE = "spiffe"

// ConfigOrkersRule prefixes the rule a decision admitted by an auth.orkers
// entry records: config:orkers/<index>.
const ConfigOrkersRule = "config:orkers"

// CompileConfiguration validates configuration's subjects, once, at boot.
func CompileConfiguration(c Configuration) ([]Binding, error) {
	var out []Binding
	if c.BreakGlass {
		sel, err := ParseSubject("serviceaccount:" + BreakGlassAccount)
		if err != nil {
			return nil, err
		}
		out = append(out, Binding{Name: BreakGlassRule, Role: RoleAdmin, Scope: Scope{Kind: ScopeDeployment},
			Subjects: []Selector{sel}, Rule: BreakGlassRule, FromConfiguration: true})
	}
	seenOrker := map[OrkerEntry]bool{}
	// An attested: spiffe entry is parsed with ParseAttestedSubject, whose
	// wildcards authn.CompileAttested bounds; whoever compiles auth.orkers
	// compiles both.
	for i, o := range c.Orkers {
		parse := ParseSubject
		if o.Attested == attestedSPIFFE {
			parse = ParseAttestedSubject
		}
		sel, err := parse(o.Subject)
		if err != nil {
			return nil, fmt.Errorf("auth.orkers[%d]: %w", i, err)
		}
		if err := names.CheckPool(o.Pool); err != nil {
			return nil, fmt.Errorf("auth.orkers[%d]: %w", i, err)
		}
		if seenOrker[o] {
			return nil, fmt.Errorf("auth.orkers lists subject %q at pool %q twice", o.Subject, o.Pool)
		}
		seenOrker[o] = true
		name := fmt.Sprintf("%s/%d", ConfigOrkersRule, i)
		out = append(out, Binding{Name: name, Role: RoleOrker, Scope: Scope{Kind: ScopePool, Pool: o.Pool},
			Subjects: []Selector{sel}, OrkerIDsAny: o.OrkerIDsAny, Rule: name, FromConfiguration: true, Attested: o.Attested,
			attestation: c.OrkerAttestation})
	}
	if len(c.Admins) == 0 {
		return out, nil
	}
	b := Binding{
		Name: ConfigAdminsRule, Role: RoleAdmin, Scope: Scope{Kind: ScopeDeployment},
		Rule: ConfigAdminsRule, FromConfiguration: true,
	}
	seen := map[string]bool{}
	for _, s := range c.Admins {
		sel, err := ParseSubject(s)
		if err != nil {
			return nil, fmt.Errorf("auth.admins: %w", err)
		}
		if seen[s] {
			return nil, fmt.Errorf("auth.admins lists %q twice", s)
		}
		seen[s] = true
		b.Subjects = append(b.Subjects, sel)
	}
	return append(out, b), nil
}

// Compile turns a stored document into a policy, with configuration's
// bindings beside its own. It refuses what no decision could be made
// against (an unknown permission or role, a subject or scope that does not
// parse, a bound exceeded); the checks a write adds are Validate's. A nil
// document is a deployment that never wrote one: only configuration grants.
func Compile(doc *orkstackv1.AccessDocument, configured []Binding, readAt time.Time) (*Policy, error) {
	p := &Policy{ReadAt: readAt, roles: map[string]map[Permission]bool{}, disabled: map[string]bool{},
		configured: slices.Clone(configured)}
	for _, b := range configured {
		if b.Attested != "" && b.attestation != "" {
			p.attestation = b.attestation
		}
	}
	if doc == nil {
		return p, nil
	}
	if v := doc.GetSchemaVersion(); v != AccessSchemaVersion {
		return nil, fmt.Errorf("%w: schema_version %d is not one this release reads (%d)", ErrInvalidDocument, v, AccessSchemaVersion)
	}
	p.Revision = doc.GetRevision()
	if n := len(doc.GetRoles()); n > MaxCustomRoles {
		return nil, fmt.Errorf("%w: %d custom roles, more than %d", ErrInvalidDocument, n, MaxCustomRoles)
	}
	for _, r := range doc.GetRoles() {
		if err := dsl.ValidSlug("role name", r.GetName()); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidDocument, err)
		}
		if IsBuiltInRole(r.GetName()) {
			return nil, fmt.Errorf("%w: role %q is a built-in role's name", ErrInvalidDocument, r.GetName())
		}
		if r.GetBuiltIn() {
			return nil, fmt.Errorf("%w: role %q: a stored role is never built in", ErrInvalidDocument, r.GetName())
		}
		if _, dup := p.roles[r.GetName()]; dup {
			return nil, fmt.Errorf("%w: role %q is declared twice", ErrInvalidDocument, r.GetName())
		}
		perms := make(map[Permission]bool, len(r.GetPermissions()))
		for _, name := range r.GetPermissions() {
			if !Known(Permission(name)) {
				return nil, fmt.Errorf("%w: role %q lists %q, which is not in the catalogue", ErrInvalidDocument, r.GetName(), name)
			}
			if perms[Permission(name)] {
				return nil, fmt.Errorf("%w: role %q lists %q twice", ErrInvalidDocument, r.GetName(), name)
			}
			perms[Permission(name)] = true
		}
		p.roles[r.GetName()] = perms
	}
	if n := len(doc.GetBindings()); n > MaxBindings {
		return nil, fmt.Errorf("%w: %d bindings, more than %d", ErrInvalidDocument, n, MaxBindings)
	}
	names := map[string]bool{}
	for _, b := range doc.GetBindings() {
		cb, err := compileBinding(b, p)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidDocument, err)
		}
		if names[cb.Name] {
			return nil, fmt.Errorf("%w: binding %q is declared twice", ErrInvalidDocument, cb.Name)
		}
		names[cb.Name] = true
		p.bindings = append(p.bindings, cb)
	}
	if n := len(doc.GetServiceAccounts()); n > MaxServiceAccounts {
		return nil, fmt.Errorf("%w: %d service accounts, more than %d", ErrInvalidDocument, n, MaxServiceAccounts)
	}
	p.accounts = make(map[string]ServiceAccount, len(doc.GetServiceAccounts()))
	for _, sa := range doc.GetServiceAccounts() {
		account, err := compileServiceAccount(sa)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidDocument, err)
		}
		if _, dup := p.accounts[sa.GetName()]; dup {
			return nil, fmt.Errorf("%w: service account %q is declared twice", ErrInvalidDocument, sa.GetName())
		}
		p.accounts[sa.GetName()] = account
	}
	for _, id := range doc.GetDisabled() {
		if id == "" || len(id) > MaxPrincipalIDBytes || !printable(id) {
			return nil, fmt.Errorf("%w: disabled principal %q is not a principal id of 1 to %d printable bytes", ErrInvalidDocument, id, MaxPrincipalIDBytes)
		}
		if p.disabled[id] {
			return nil, fmt.Errorf("%w: principal %q is disabled twice", ErrInvalidDocument, id)
		}
		p.disabled[id] = true
	}
	return p, nil
}

func compileBinding(b *orkstackv1.Binding, p *Policy) (Binding, error) {
	if err := dsl.ValidSlug("binding name", b.GetName()); err != nil {
		return Binding{}, err
	}
	if _, ok := p.RolePermissions(b.GetRole()); !ok {
		hint := ""
		if snake := strings.ReplaceAll(b.GetRole(), "-", "_"); snake != b.GetRole() {
			if _, ok := p.RolePermissions(snake); ok {
				hint = ": write it " + snake
			}
		}
		return Binding{}, fmt.Errorf("binding %q names role %q, which is neither built in nor declared%s", b.GetName(), b.GetRole(), hint)
	}
	scope, err := ParseScope(b.GetScope())
	if err != nil {
		return Binding{}, fmt.Errorf("binding %q: %w", b.GetName(), err)
	}
	if b.GetScopeId() != "" && scope.Kind != ScopeNamespace && scope.Kind != ScopeOrkflow {
		return Binding{}, fmt.Errorf("binding %q: only a namespace or Orkflow scope is pinned", b.GetName())
	}
	if b.GetOrkerIdsAny() && b.GetRole() != RoleOrker {
		return Binding{}, fmt.Errorf("binding %q: orker_ids_any is only for the %s role", b.GetName(), RoleOrker)
	}
	if b.GetFromConfiguration() {
		return Binding{}, fmt.Errorf("binding %q: a stored binding is never from configuration", b.GetName())
	}
	if b.GetAttested() != "" {
		return Binding{}, fmt.Errorf("binding %q: attested is output only: an attested binding is an auth.orkers entry's", b.GetName())
	}
	if b.GetPin() != orkstackv1.BindingPin_BINDING_PIN_UNSPECIFIED || b.GetPinnedAt() != nil {
		return Binding{}, fmt.Errorf("binding %q: pin and pinned_at are output only, never stored", b.GetName())
	}
	n := len(b.GetSubjects())
	if n == 0 || n > MaxSubjectsPerBinding {
		return Binding{}, fmt.Errorf("binding %q has %d subjects; a binding has 1 to %d", b.GetName(), n, MaxSubjectsPerBinding)
	}
	cb := Binding{Name: b.GetName(), Role: b.GetRole(), Scope: scope, ScopeID: b.GetScopeId(),
		OrkerIDsAny: b.GetOrkerIdsAny(), Rule: "binding:" + b.GetName()}
	seen := map[string]bool{}
	for _, s := range b.GetSubjects() {
		sel, err := ParseSubject(s)
		if err != nil {
			return Binding{}, fmt.Errorf("binding %q: %w", b.GetName(), err)
		}
		if seen[s] {
			return Binding{}, fmt.Errorf("binding %q lists subject %q twice", b.GetName(), s)
		}
		seen[s] = true
		cb.Subjects = append(cb.Subjects, sel)
	}
	return cb, nil
}

// ServiceAccount is one service account of the document, compiled: the keys
// its assertions verify under, by RFC 7638 thumbprint, and the Orker it
// names, if any.
type ServiceAccount struct {
	Name    string
	Keys    jwt.Static
	OrkerID string
}

// ServiceAccount returns the document's service account name. A policy past
// its document's stale limit serves configuration's principals only, so it
// knows no service account.
func (p *Policy) ServiceAccount(name string) (ServiceAccount, bool) {
	if p == nil || p.configOnly {
		return ServiceAccount{}, false
	}
	sa, ok := p.accounts[name]
	return sa, ok
}

func compileServiceAccount(sa *orkstackv1.ServiceAccount) (ServiceAccount, error) {
	out := ServiceAccount{Name: sa.GetName(), OrkerID: sa.GetOrkerId(), Keys: jwt.Static{}}
	if err := ValidServiceAccountName(sa.GetName()); err != nil {
		return out, err
	}
	if sa.GetName() == BreakGlassAccount {
		return out, fmt.Errorf("service account name %q is reserved for break-glass", BreakGlassAccount)
	}
	if n := len(sa.GetKeys()); n > MaxServiceAccountKeys {
		return out, fmt.Errorf("service account %q has %d keys, more than %d", sa.GetName(), n, MaxServiceAccountKeys)
	}
	if id := sa.GetOrkerId(); id != "" && (len(id) > MaxPrincipalIDBytes || !printable(id)) {
		return out, fmt.Errorf("service account %q: orker_id is not 1 to %d printable bytes", sa.GetName(), MaxPrincipalIDBytes)
	}
	kids := map[string]bool{}
	for i, k := range sa.GetKeys() {
		key, err := jwt.ParsePublicKeyPEM([]byte(k.GetPublicKeyPem()))
		if err != nil {
			return out, fmt.Errorf("service account %q key %d: %w", sa.GetName(), i, err)
		}
		thumb, err := key.Thumbprint()
		if err != nil {
			return out, fmt.Errorf("service account %q key %d: %w", sa.GetName(), i, err)
		}
		if kid := k.GetKid(); kid != "" && kid != thumb {
			return out, fmt.Errorf("service account %q key %d: kid is not the key's RFC 7638 thumbprint", sa.GetName(), i)
		}
		if kids[thumb] {
			return out, fmt.Errorf("service account %q lists one key twice", sa.GetName())
		}
		kids[thumb] = true
		out.Keys[thumb] = key
	}
	return out, nil
}

// IssuerFacts is what validation needs to know of one trusted issuer.
type IssuerFacts struct {
	// Claims are the claims a binding may select on, besides `sub`.
	Claims []string
}

// ValidateOptions are the facts a write is validated against.
type ValidateOptions struct {
	// Issuer looks a trusted issuer up by name.
	Issuer func(name string) (IssuerFacts, bool)
	// NamespaceExists reports whether a namespace exists, or an error when
	// that cannot be read now: Validate then answers ErrFactUnreadable, never
	// that the namespace does not exist.
	NamespaceExists func(name string) (bool, error)
	// AdminsConfigured is true when auth.admins names at least one subject.
	AdminsConfigured bool
}

// Validate is Compile with the rules a write adds (authn-authz.md §6.2): a
// namespace scope naming no namespace, a selector on a claim its issuer does
// not keep, and a document that leaves nobody but configuration able to
// hold access.write while auth.admins is empty are refused. It returns the
// warnings a write shows: a scope naming an Orkflow's namespace that does
// not exist yet, and a subject naming an issuer this engine does not trust.
func Validate(doc *orkstackv1.AccessDocument, opts ValidateOptions) (warnings []string, err error) {
	p, err := Compile(doc, nil, time.Time{})
	if err != nil {
		return nil, err
	}
	writers := false
	exists := func(b Binding) (bool, error) {
		if opts.NamespaceExists == nil {
			return true, nil
		}
		ok, err := opts.NamespaceExists(b.Scope.Namespace)
		if err != nil {
			return false, fmt.Errorf("%w: binding %q: whether namespace %q exists could not be read: %w", ErrFactUnreadable, b.Name, b.Scope.Namespace, err)
		}
		return ok, nil
	}
	for _, b := range p.bindings {
		switch b.Scope.Kind {
		case ScopeNamespace:
			ok, err := exists(b)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("%w: binding %q names namespace %q, which does not exist", ErrInvalidDocument, b.Name, b.Scope.Namespace)
			}
		case ScopeOrkflow:
			ok, err := exists(b)
			if err != nil {
				return nil, err
			}
			if !ok {
				warnings = append(warnings, fmt.Sprintf("binding %q names namespace %q, which does not exist yet", b.Name, b.Scope.Namespace))
			}
		}
		for _, sel := range b.Subjects {
			if sel.issuer == "" || opts.Issuer == nil {
				continue
			}
			facts, ok := opts.Issuer(sel.issuer)
			if !ok {
				warnings = append(warnings, fmt.Sprintf("binding %q: subject %q names issuer %q, which this engine does not trust", b.Name, sel.raw, sel.issuer))
				continue
			}
			for _, c := range sel.claims {
				if c.name != "sub" && !slices.Contains(facts.Claims, c.name) {
					return nil, fmt.Errorf("%w: binding %q: subject %q selects on claim %q, which issuer %q does not keep (its claims list)",
						ErrInvalidDocument, b.Name, sel.raw, c.name, sel.issuer)
				}
			}
		}
		if b.Scope.Kind == ScopeDeployment && p.bindingGrants(b, PermAccessWrite) {
			writers = true
		}
	}
	if !writers && !opts.AdminsConfigured {
		return nil, fmt.Errorf("%w: no binding at the deployment grants %s and auth.admins is empty: nobody could change access again",
			ErrInvalidDocument, PermAccessWrite)
	}
	return warnings, nil
}

// PinsWithin reports whether any binding is pinned to an incarnation inside
// namespace: the namespace itself or one of its Orkflows. Only then can a
// decision there depend on which incarnation a request reads, so only then
// need its ids be read (authn-authz.md §6.2).
func (p *Policy) PinsWithin(namespace string) bool {
	if p == nil {
		return false
	}
	for b := range p.allBindings {
		if b.ScopeID != "" && b.Scope.Namespace == namespace {
			return true
		}
	}
	return false
}

// OrkerRefusal is one pool at which the engine refuses an Orker its
// Orker-only permissions, and why; an empty Pool is every pool.
type OrkerRefusal struct {
	Pool   string
	Reason string
}

// OrkerRefusals is what the engine refuses sub as an Orker, which GetSignin
// tells it (e63-design.md §4.3): one every-pool row when a disabled entry
// names it by any key; otherwise, under auth.orker_attestation enforce, a row
// per attested pool at which a binding matching sub grants one of the four
// and the rule refuses it. An Orker that matches no binding gets no row: it
// holds nothing, and its empty permissions say so.
func (p *Policy) OrkerRefusals(sub *Subject) []OrkerRefusal {
	if p == nil || sub == nil || sub.ID == "" {
		return nil
	}
	if p.DisabledSubject(sub) {
		return []OrkerRefusal{{Reason: ReasonPrincipalDisabled}}
	}
	if p.attestation != AttestationEnforce {
		return nil
	}
	var out []OrkerRefusal
	seen := map[string]bool{}
	for b := range p.allBindings {
		if b.Scope.Kind != ScopePool || seen[b.Scope.Pool] {
			continue
		}
		r := Resource{Pool: b.Scope.Pool}
		for _, perm := range orkerPermissions {
			if _, ok := p.grantsBy(b, perm, r, sub); ok && p.attestationRefuses(b, perm, r, sub) && !p.grantedOtherwise(sub, perm, r) {
				seen[b.Scope.Pool] = true
				out = append(out, OrkerRefusal{Pool: b.Scope.Pool, Reason: ReasonOrkerNotAttested})
				break
			}
		}
	}
	return out
}

// grantedOtherwise reports whether some binding grants sub perm at r under
// the rule: a refused binding beside an admitting one refuses nothing.
func (p *Policy) grantedOtherwise(sub *Subject, perm Permission, r Resource) bool {
	for b := range p.allBindings {
		if _, ok := p.grants(b, perm, r, sub); ok {
			return true
		}
	}
	return false
}

// Attestation is the policy's auth.orker_attestation rung: off when
// configuration names no attested: entry.
func (p *Policy) Attestation() AttestationMode {
	if p == nil || p.attestation == "" {
		return AttestationOff
	}
	return p.attestation
}
