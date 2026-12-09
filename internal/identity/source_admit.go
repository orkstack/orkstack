package identity

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// SourceDeclared is what a source's spec declares that an instance's
// identity covers: its identities, its credentials, and its secrets, of
// which those whose grant is set are read through that grant.
type SourceDeclared struct {
	Identities  []SourceIdentityDecl
	Credentials []SourceGrantDecl
	Secrets     []SourceSecretDecl
}

// SourceIdentityDecl is one declared identity.
type SourceIdentityDecl struct {
	Name, Audience string
	TTLSeconds     int64
	Refresh        orkstackv1.RefreshPolicy
}

// SourceGrantDecl is one declared credential, by the grant it uses.
type SourceGrantDecl struct {
	Name, Grant string
	Refresh     orkstackv1.RefreshPolicy
}

// SourceSecretDecl is one declared secret, its source, and the grant it is
// read under ("" for one of the Orker's own sources).
type SourceSecretDecl struct {
	Name, Source, Grant string
	// Ciphertext is the base64 its provider decrypts, "" for one read.
	Ciphertext string
}

// grantOf is the grant the secret is read under, or "".
func (d SourceSecretDecl) grantOf() string { return d.Grant }

// Any reports whether d declares anything an identity covers.
func (d SourceDeclared) Any() bool {
	if len(d.Identities) > 0 || len(d.Credentials) > 0 {
		return true
	}
	for _, s := range d.Secrets {
		if s.grantOf() != "" {
			return true
		}
	}
	return false
}

// SourceAdmitAsk is one build of a source's spec to admit.
type SourceAdmitAsk struct {
	Namespace, SourceID, Source, Pool string
	// Orkflow is the Orkflow the source binds, as a grant lists it.
	Orkflow string
	// Resource is the source's, for eventsource.write.
	Resource     authz.Resource
	Digest, Save string
	// BuiltBy is the path: artifacts.SourceBuiltBy*.
	BuiltBy     string
	Restarter   string
	WithdrawNow bool
	Declared    SourceDeclared
	// Reserved are the audiences the deployment reserves (the issuer's own
	// and the API's public URL): no identity asks for one, whatever the
	// namespace's policy allows.
	Reserved []string
	// AllowedSecrets is the namespace's allowed_secrets, which judges every
	// secret's source, and a grant secret's by its provider's policy string.
	AllowedSecrets []string
	// Providers answers a provider the deployment declares, which a secret
	// read through a grant names.
	Providers func(name string) (provider.Provider, bool)
	// Writer is the principal who saves, as authentication found it, for a
	// save; a derived spec's writer is its save's.
	Writer *authz.Subject
	// SaveRecord is, for a derived spec, the record its save wrote; nil
	// when that save wrote none, which admitted the empty table.
	SaveRecord    *artifacts.SourceAdmission
	SubjectFormat Format
	TrustDomain   string
	Build         string
	Now           time.Time
}

// SourceAdmitReads are AdmitSourceSpec's reads and its one write.
type SourceAdmitReads interface {
	NamespacePolicy(ctx context.Context, namespace string, after time.Time) (artifacts.NamespacePolicy, time.Time, error)
	AccessPolicy(ctx context.Context, after time.Time) (*authz.Policy, time.Time, error)
	// PoolIdentitySupport names the pool's source hosts that advertise
	// identity support and those that do not.
	PoolIdentitySupport(ctx context.Context, pool string) (supporting, lacking []string, err error)
	WriteSourceAdmission(ctx context.Context, a artifacts.SourceAdmission) (artifacts.SourceAdmission, bool, error)
}

// SourceAdmitVerdict is one of AdmitSourceSpec's three answers.
type SourceAdmitVerdict int

const (
	SourceAdmitted SourceAdmitVerdict = iota + 1
	SourceAdmitRefused
	SourceAdmitUnavailable
)

func (v SourceAdmitVerdict) String() string {
	switch v {
	case SourceAdmitted:
		return "admitted"
	case SourceAdmitRefused:
		return "refused"
	case SourceAdmitUnavailable:
		return "unavailable"
	}
	return fmt.Sprintf("SourceAdmitVerdict(%d)", int(v))
}

// The causes of a refusal.
const (
	AdmitCauseRefresh  = "refresh"
	AdmitCauseSubject  = "subject"
	AdmitCauseWidened  = "table-widened"
	AdmitCauseAudience = "audience"
	AdmitCauseGrant    = "grant"
	AdmitCauseSecret   = "secret"
	AdmitCauseWriter   = "writer"
	AdmitCausePool     = "pool"
	AdmitCauseConflict = "conflict"
	AdmitCauseSave     = "save-record"
	AdmitCauseInvalid  = "invalid"
)

// reasonPoolNoIdentitySupport is a pool none of whose source hosts can hold
// an identity.
const reasonPoolNoIdentitySupport = "POOL_NO_IDENTITY_SUPPORT"

// SourceAdmitAnswer is AdmitSourceSpec's answer. A refusal has its Cause,
// the Reason a run's admission gives for the same fault, its Message, and
// whether the reconcile pass tries the build again (Retryable). An admitted
// save carries the Binding line its answer prints, and a Warning naming the
// source hosts of its pool that cannot hold an identity.
type SourceAdmitAnswer struct {
	Verdict   SourceAdmitVerdict
	Cause     string
	Reason    string
	Message   string
	Retryable bool
	Record    *artifacts.SourceAdmission
	Binding   string
	Warning   string
}

func admitRefused(cause, reason string, retryable bool, format string, args ...any) SourceAdmitAnswer {
	return SourceAdmitAnswer{Verdict: SourceAdmitRefused, Cause: cause, Reason: reason, Retryable: retryable, Message: fmt.Sprintf(format, args...)}
}

func admitUnavailable(format string, args ...any) SourceAdmitAnswer {
	return SourceAdmitAnswer{Verdict: SourceAdmitUnavailable, Message: fmt.Sprintf(format, args...)}
}

// AdmitSourceSpec admits one build of a source's spec, and writes its
// admission record before the spec can be scheduled (docs/TASK_IDENTITY.md,
// "An event source's instance"). Every path that builds a spec calls it: a
// save, a restart, a hand-over and a rebuild of a missing spec. A spec that
// declares nothing an identity covers is admitted and writes nothing. It
// answers admitted, refused with its cause, or unavailable when a read or
// the write was not answered; nothing is written for a refusal.
//
// ask.Declared must be what the spec itself declares (DeclaredFromSpec):
// SourceStillAllowed takes a spec that declares nothing and has no record
// as one that was never admitted anything, so a declaration admitted here
// that the spec does not carry would not be judged again if its record
// were lost.
func AdmitSourceSpec(ctx context.Context, r SourceAdmitReads, ask SourceAdmitAsk) SourceAdmitAnswer {
	derived := ask.BuiltBy != artifacts.SourceBuiltBySave
	if derived && ask.SaveRecord != nil {
		s := ask.SaveRecord
		if s.Namespace != ask.Namespace || s.EventSourceID != ask.SourceID || s.EventSource != ask.Source ||
			s.Save != ask.Save || s.Orkflow != ask.Orkflow || s.BuiltBy != artifacts.SourceBuiltBySave {
			return admitRefused(AdmitCauseSave, ReasonNotAdmitted, false,
				"the record handed to this %s of source %s is not the record its save %s wrote", ask.BuiltBy, ask.Source, ask.Save)
		}
	}
	if !ask.Declared.Any() {
		return SourceAdmitAnswer{Verdict: SourceAdmitted}
	}
	for _, id := range ask.Declared.Identities {
		if id.Refresh == orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT {
			return admitRefused(AdmitCauseRefresh, "INVALID_ARGUMENT", false,
				"identity %q: an event source's identity and credential must be refreshed `required`", id.Name)
		}
	}
	for _, c := range ask.Declared.Credentials {
		if c.Refresh == orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT {
			return admitRefused(AdmitCauseRefresh, "INVALID_ARGUMENT", false,
				"credential %q: an event source's identity and credential must be refreshed `required`", c.Name)
		}
	}
	if answer, ok := admitSubjects(ask); !ok {
		return answer
	}
	policy, _, err := r.NamespacePolicy(ctx, ask.Namespace, time.Time{})
	if err != nil {
		return admitUnavailable("namespace %s's identity policy could not be read", ask.Namespace)
	}
	table := admitTable(ask, policy)
	if derived {
		// Checked first: a newer build is never the writer's consent to
		// more than the save admitted.
		if entry, ok := subsetOf(table, ask.SaveRecord); !ok {
			return admitRefused(AdmitCauseWidened, ReasonNotAdmitted, false,
				"the spec this %s builds holds %q, which the save it derives from did not admit; re-save the source", ask.BuiltBy, entry)
		}
	}
	for _, e := range table {
		if e.Audience != "" && AudienceReserved(ask.Reserved, e.Audience) {
			return admitRefused(AdmitCauseAudience, ReasonAudienceReserved, false,
				"identity %q asks for audience %q, which this deployment reserves", e.Name, e.Audience)
		}
	}
	for _, e := range table {
		if e.Audience != "" && !AudienceAllowed(policy.Audiences, e.Audience) {
			return admitRefused(AdmitCauseAudience, ReasonNotPermitted, true,
				"identity %q asks for audience %q, which namespace %s does not allow", e.Name, e.Audience, ask.Namespace)
		}
	}
	for _, e := range table {
		if e.Grant == "" {
			continue
		}
		g, ok := policy.Grants[e.Grant]
		if !ok || g.Provider != e.Provider || g.Principal != e.Principal {
			return admitRefused(AdmitCauseGrant, "GRANT_NOT_PERMITTED", true, "%q uses grant %q, which namespace %s does not hold", e.Name, e.Grant, ask.Namespace)
		}
		if !grantListsSource(g, ask.Source, ask.Orkflow) {
			return admitRefused(AdmitCauseGrant, "GRANT_NOT_PERMITTED", true,
				"%q uses grant %q, which does not list event source %s bound to %s", e.Name, e.Grant, ask.Source, ask.Orkflow)
		}
	}
	for _, s := range ask.Declared.Secrets {
		if s.grantOf() != "" {
			if refused := checkSourceGrantSecret(ask, policy, s); refused != nil {
				return *refused
			}
			continue
		}
		if err := dsl.CheckSecretSource(ask.AllowedSecrets, s.Source); err != nil {
			return admitRefused(AdmitCauseSecret, ReasonReferenceNotAllowed, true,
				"secret %q: namespace %s's allowed_secrets does not admit %s", s.Name, ask.Namespace, s.Source)
		}
	}
	access, _, err := r.AccessPolicy(ctx, time.Time{})
	if err != nil || access == nil {
		return admitUnavailable("the access document could not be read")
	}
	writer, binding, refusal, ok := admitWriter(ask, access)
	if !ok {
		return refusal
	}
	supporting, lacking, err := r.PoolIdentitySupport(ctx, ask.Pool)
	if err != nil {
		return admitUnavailable("the source hosts of pool %s could not be listed", ask.Pool)
	}
	var warning string
	switch {
	case len(supporting) == 0 && len(lacking) > 0:
		return admitRefused(AdmitCausePool, reasonPoolNoIdentitySupport, true,
			"no source host of pool %s can hold an identity: %s", ask.Pool, strings.Join(lacking, ", "))
	case len(lacking) > 0:
		warning = fmt.Sprintf("source hosts of pool %s that cannot hold an identity will not run this source: %s", ask.Pool, strings.Join(lacking, ", "))
	}
	record := artifacts.SourceAdmission{
		Namespace: ask.Namespace, EventSource: ask.Source, EventSourceID: ask.SourceID, Pool: ask.Pool, Orkflow: ask.Orkflow,
		ServiceSpecSHA256: ask.Digest, Save: ask.Save, BuiltBy: ask.BuiltBy, Restarter: ask.Restarter,
		WithdrawNow: ask.WithdrawNow, Table: table, Writer: writer, WriterBinding: binding,
		SubjectFormat: string(ask.SubjectFormat), TrustDomain: ask.TrustDomain, AdmittedAt: ask.Now, Build: ask.Build,
	}
	if derived && ask.SaveRecord != nil {
		record.WithdrawNow = ask.SaveRecord.WithdrawNow
	}
	if why := artifacts.CheckSourceAdmission(record); why != "" {
		return admitRefused(AdmitCauseInvalid, "INVALID_ARGUMENT", false, "source %s cannot be admitted: %s", ask.Source, why)
	}
	stands, _, err := r.WriteSourceAdmission(ctx, record)
	switch {
	case errors.Is(err, artifacts.ErrSourceAdmissionConflict):
		return admitRefused(AdmitCauseConflict, ReasonNotAdmitted, false,
			"another admission record of source %s's spec and save admits something else", ask.Source)
	case errors.Is(err, artifacts.ErrSourceAdmissionInvalid):
		return admitRefused(AdmitCauseInvalid, "INVALID_ARGUMENT", false, "source %s cannot be admitted: %v", ask.Source, err)
	case err != nil:
		return admitUnavailable("the admission record of source %s could not be written", ask.Source)
	}
	return SourceAdmitAnswer{Verdict: SourceAdmitted, Record: &stands, Warning: warning,
		Binding: fmt.Sprintf("allowed by binding %s, subject %s", binding.Name, binding.Selector)}
}

// admitSubjects refuses a source whose instance's subject, or a grant
// login's, would not fit in either form.
func admitSubjects(ask SourceAdmitAsk) (SourceAdmitAnswer, bool) {
	grants := []string{""}
	for _, c := range ask.Declared.Credentials {
		grants = append(grants, c.Grant)
	}
	for _, s := range ask.Declared.Secrets {
		if g := s.grantOf(); g != "" {
			grants = append(grants, g)
		}
	}
	for _, g := range grants {
		s := Subject{Namespace: ask.Namespace, EventSource: ask.Source, Grant: g}
		if err := s.Fits(ask.SubjectFormat, ask.TrustDomain); err != nil {
			if errors.Is(err, errSubjectTooLong) {
				return admitRefused(AdmitCauseSubject, ReasonSubjectTooLong, false, "event source %s: %v", ask.Source, err), false
			}
			return admitRefused(AdmitCauseSubject, "INVALID_ARGUMENT", false, "event source %s: %v", ask.Source, err), false
		}
	}
	return SourceAdmitAnswer{}, true
}

// admitTable is the record's table: each identity by its name and audience,
// each credential and grant-backed secret by its name, its grant and the
// provider and principal the grant has now. A grant the policy no longer
// holds takes the pin its save recorded, so its withdrawal is judged as the
// grant's and not as a widened table.
func admitTable(ask SourceAdmitAsk, policy artifacts.NamespacePolicy) []artifacts.SourceAdmitted {
	var table []artifacts.SourceAdmitted
	for _, id := range ask.Declared.Identities {
		table = append(table, artifacts.SourceAdmitted{Name: id.Name, Audience: id.Audience, TTLSeconds: id.TTLSeconds})
	}
	pinned := func(name, grant string) artifacts.SourceAdmitted {
		e := artifacts.SourceAdmitted{Name: name, Grant: grant}
		if g, ok := policy.Grants[grant]; ok {
			e.Provider, e.Principal = g.Provider, g.Principal
		} else if ask.SaveRecord != nil {
			for _, saved := range ask.SaveRecord.Table {
				if saved.Name == name && saved.Grant == grant {
					e.Provider, e.Principal = saved.Provider, saved.Principal
				}
			}
		}
		return e
	}
	for _, c := range ask.Declared.Credentials {
		table = append(table, pinned(c.Name, c.Grant))
	}
	for _, s := range ask.Declared.Secrets {
		if g := s.grantOf(); g != "" {
			table = append(table, pinned(s.Name, g))
		}
	}
	return table
}

// subsetOf reports whether every entry of table is in the save's record,
// with no longer a lifetime; the first that is not is named. A save that
// wrote no record admitted the empty table.
func subsetOf(table []artifacts.SourceAdmitted, save *artifacts.SourceAdmission) (string, bool) {
	for _, e := range table {
		found := false
		if save != nil {
			for _, s := range save.Table {
				if s.Name == e.Name && s.Audience == e.Audience && s.Grant == e.Grant &&
					s.Provider == e.Provider && s.Principal == e.Principal && e.TTLSeconds <= s.TTLSeconds {
					found = true
					break
				}
			}
		}
		if !found {
			return e.Name, false
		}
	}
	return "", true
}

// admitWriter is the writer and the binding the record names: at a save,
// the binding that grants the writer eventsource.write on the source now,
// the principal's own first; for a derived spec, its save's, still judged
// on the access document.
func admitWriter(ask SourceAdmitAsk, access *authz.Policy) (string, artifacts.SourceWriterBinding, SourceAdmitAnswer, bool) {
	if ask.BuiltBy != artifacts.SourceBuiltBySave {
		save := ask.SaveRecord
		if save == nil {
			return "", artifacts.SourceWriterBinding{}, admitRefused(AdmitCauseWidened, ReasonNotAdmitted, false,
				"the save this %s derives from wrote no admission record; re-save the source", ask.BuiltBy), false
		}
		b := save.WriterBinding
		if ok, why := access.StillGrants(authz.BinderBinding{Name: b.Name, Selector: b.Selector, Role: b.Role, Scope: b.Scope},
			save.Writer, authz.PermEventSourceWrite, ask.Resource); !ok {
			return "", artifacts.SourceWriterBinding{}, admitRefused(AdmitCauseWriter, "PERMISSION_DENIED", false,
				"writer %s no longer holds eventsource.write through binding %s: %s", save.Writer, b.Name, why), false
		}
		return save.Writer, b, SourceAdmitAnswer{}, true
	}
	if ask.Writer == nil || ask.Writer.ID == "" {
		return "", artifacts.SourceWriterBinding{}, admitRefused(AdmitCauseWriter, "PERMISSION_DENIED", false,
			"a source that declares an identity is saved only by a verified principal"), false
	}
	got, ok := access.GrantingBinding(ask.Writer, authz.PermEventSourceWrite, ask.Resource)
	if !ok {
		return "", artifacts.SourceWriterBinding{}, admitRefused(AdmitCauseWriter, "PERMISSION_DENIED", false,
			"%s holds eventsource.write on event source %s through no binding", ask.Writer.ID, ask.Source), false
	}
	return ask.Writer.ID, artifacts.SourceWriterBinding{Name: got.Name, Selector: got.Selector, Role: got.Role, Scope: got.Scope}, SourceAdmitAnswer{}, true
}

// grantListsSource is whether g admits this source bound to this Orkflow.
func grantListsSource(g artifacts.Grant, source, orkflow string) bool {
	for _, e := range g.EventSources {
		if e.Source == source && e.Orkflow == orkflow {
			return true
		}
	}
	return false
}

// DeclaredFromSpec is what a source's spec declares, as AdmitSourceSpec
// takes it. SourceStillAllowed asks the spec itself (DeclaresIdentity); the
// two agree on every spec (TestDeclaredFromSpec_AgreesWithTheSpec).
func DeclaredFromSpec(spec eventsources.ServiceSpec) SourceDeclared {
	var d SourceDeclared
	for _, id := range spec.Identities {
		d.Identities = append(d.Identities, SourceIdentityDecl{Name: id.Name, Audience: id.Audience,
			TTLSeconds: int64(id.TTLSeconds), Refresh: refreshOfSpec(id.Refresh)})
	}
	for _, c := range spec.Credentials {
		d.Credentials = append(d.Credentials, SourceGrantDecl{Name: c.Name, Grant: c.Grant, Refresh: refreshOfSpec(c.Refresh)})
	}
	for _, s := range spec.Secrets {
		d.Secrets = append(d.Secrets, SourceSecretDecl{Name: s.Name, Source: s.Source, Grant: s.Grant, Ciphertext: s.Ciphertext})
	}
	return d
}

// refreshOfSpec is a spec's refresh word as a policy. A word this release
// does not know is BEST_EFFORT, which admission refuses: it never admits a
// policy it cannot name.
func refreshOfSpec(word string) orkstackv1.RefreshPolicy {
	v, ok := orkstackv1.RefreshPolicy_value[word]
	if !ok || orkstackv1.RefreshPolicy(v) == orkstackv1.RefreshPolicy_REFRESH_POLICY_UNSPECIFIED {
		return orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT
	}
	return orkstackv1.RefreshPolicy(v)
}

// checkSourceGrantSecret judges one secret read through a grant as a task's
// is judged at its submit (CheckGrants): its source names a provider this
// deployment declares and the grant's own, the provider accepts the
// reference, a ciphertext is standard base64, and the reference's policy
// string is inside the namespace's allowed_secrets. The grant itself, and
// whether it lists the source, were judged with the table. Nil admits it.
func checkSourceGrantSecret(ask SourceAdmitAsk, policy artifacts.NamespacePolicy, s SourceSecretDecl) *SourceAdmitAnswer {
	refuse := func(cause, reason, format string, args ...any) *SourceAdmitAnswer {
		a := admitRefused(cause, reason, true, "secret %q: "+format, append([]any{s.Name}, args...)...)
		return &a
	}
	if ask.Providers == nil {
		a := admitUnavailable("this engine declares no providers, so secret %q cannot be judged", s.Name)
		return &a
	}
	grant := policy.Grants[s.Grant]
	name, locator, _ := provider.SplitSource(s.Source)
	if _, ok := ask.Providers(name); !ok {
		return refuse(AdmitCauseGrant, provider.ReasonProviderUnknown, "this deployment declares no provider %q", name)
	}
	if name != grant.Provider {
		return refuse(AdmitCauseGrant, provider.ReasonGrantNotPermitted, "its source is provider %q's, and grant %q is for provider %q", name, s.Grant, grant.Provider)
	}
	p, _ := ask.Providers(name)
	ref := provider.Ref{Kind: provider.KindSecret, Locator: locator}
	if s.Ciphertext != "" {
		raw, err := base64.StdEncoding.Strict().DecodeString(s.Ciphertext)
		if err != nil {
			return refuse(AdmitCauseGrant, provider.ReasonProviderRequestInvalid, "its ciphertext is not standard base64")
		}
		ref.Ciphertext = raw
	}
	if _, err := p.Parse(ref); err != nil {
		return refuse(AdmitCauseGrant, provider.ReasonProviderRequestInvalid, "provider %q: %v", name, err)
	}
	str, err := provider.Policy(p, ref, grant.Principal)
	if err != nil {
		return refuse(AdmitCauseGrant, provider.ReasonProviderRequestInvalid, "%v", err)
	}
	if len(ask.AllowedSecrets) > 0 {
		if err := dsl.CheckSecretSource(ask.AllowedSecrets, str); err != nil {
			return refuse(AdmitCauseSecret, ReasonReferenceNotAllowed, "namespace %s's allowed_secrets does not admit %s", ask.Namespace, str)
		}
	}
	return nil
}
