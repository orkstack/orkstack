package orker

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// What an event source's instance holds through the engine
// (docs/TASK_IDENTITY.md, "An event source's instance"): its grant logins,
// and what it reads through them. Nothing of a grant is ever taken from the
// spec: the engine's answer to the instance's mint names each grant's
// provider, principal and audience, from the admission record it signs
// from, and the ceiling every login is held to.

// instanceGrants is what an instance holds through the engine: the secrets
// read through its grants, which its workspace writes, and, for as long as the
// instance runs, the identity tokens and credentials its source declares
// (instance_holdings.go). Its logins are closed once the secrets are read,
// unless a credential is kept through them.
type instanceGrants struct {
	secrets []secretValue
	// masked are every value the logins handed over to be masked (a
	// secret's other forms among them), which the instance's own mask takes
	// with its workspace's secrets before its container starts.
	masked []secretValue

	// holdings is what outlives the setup (instance_holdings.go): none for a
	// spec that declares no identity and no credential.
	holdings
}

// value is the secret read through a grant under name; none for a nil
// holding.
func (g *instanceGrants) value(name string) ([]byte, bool) {
	if g == nil {
		return nil, false
	}
	for _, s := range g.secrets {
		if s.name == name {
			return s.value, true
		}
	}
	return nil, false
}

// instanceMintAnswer is what an instance's failed mint means: an instance
// never stops for one, and asks again for as long as it may, except where
// the engine says, at an attempt's start, that this Orker may not mint at
// the source's pool.
type instanceMintAnswer struct {
	end     bool
	reason  string
	message string
}

// mapInstanceMintAnswer is the Orker's reading of an instance's failed mint
// (§3.7, the instance's row of §10): SOURCE_HOST_NOT_PERMITTED ends the
// attempt at its start and is asked again at a refresh; every other answer,
// IDENTITY_REVOKED included, is asked again, and the source's own workflow
// decides any pause.
func mapInstanceMintAnswer(err error, atStart bool) instanceMintAnswer {
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		return instanceMintAnswer{reason: eventsources.ReasonIdentityUnavailable, message: "the engine could not be asked: " + err.Error()}
	}
	msg := cerr.Message()
	if held := cerr.Meta().Get("Ork-Held"); held != "" {
		msg += " (held=" + held + ")"
	}
	if cerr.Code() == connect.CodePermissionDenied && strings.HasPrefix(cerr.Message(), eventsources.ReasonHostNotPermitted) {
		return instanceMintAnswer{end: atStart, reason: eventsources.ReasonHostNotPermitted, message: msg}
	}
	return instanceMintAnswer{reason: eventsources.ReasonIdentityUnavailable, message: fmt.Sprintf("the engine answered %s: %s", cerr.Code(), msg)}
}

// holdInstanceGrants logs an instance in through each grant its spec reads a
// secret under or issues a credential through, reads those secrets, and
// closes the logins unless a credential is kept through them: within the setup
// budget, by the one retry rule. It also prepares the identities and
// credentials the spec declares, which activate puts in place under root, the
// instance's workspace, once that exists. Nil holds nothing, for a spec that
// reads no secret through a grant and declares no identity or credential.
func (d *OCIDispatcher) holdInstanceGrants(ctx context.Context, ref *orkstackv1.InstanceRef, spec *eventsources.ServiceSpec, root string, logger *slog.Logger) (_ *instanceGrants, failure *instanceFailure) {
	var granted []eventsources.SpecSecret
	var names []string
	addGrant := func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	for _, s := range spec.Secrets {
		if s.Grant == "" {
			continue
		}
		if !singlePathElement(s.Name) {
			return nil, instanceFail(eventsources.ReasonSecretNotPermitted, "a secret's name is a file's name, which %q cannot be", sourcehost.SafeWord(s.Name, 64))
		}
		granted = append(granted, s)
		addGrant(s.Grant)
	}
	for _, c := range spec.Credentials {
		if !singlePathElement(c.Name) {
			return nil, instanceFail(eventsources.ReasonCredentialRefused, "a credential's name is a directory's name, which %q cannot be", sourcehost.SafeWord(c.Name, 64))
		}
		addGrant(c.Grant)
	}
	if len(granted) == 0 && len(spec.Credentials) == 0 && len(spec.Identities) == 0 {
		return nil, nil
	}
	if d.identityMint == nil || d.identityConfig == nil {
		return nil, &instanceFailure{Reason: eventsources.ReasonServiceHostUnfit, Cause: ReasonIdentityNotConfigured,
			Detail: "it holds an identity, a credential or a secret through a grant, and this Orker reaches no engine (orker.engine.url)"}
	}
	if len(names) > maxMintTokens {
		return nil, instanceFail(eventsources.ReasonGrantNotPermitted, "it reads through %d grants; an instance may use at most %d", len(names), maxMintTokens)
	}
	if len(spec.Identities) > maxMintTokens {
		return nil, instanceFail(eventsources.ReasonIdentityUnavailable, "it declares %d identities; an instance may hold at most %d", len(spec.Identities), maxMintTokens)
	}
	held := &instanceGrants{}
	if len(spec.Identities) > 0 || len(spec.Credentials) > 0 {
		held.prepare(d, ref, spec, root, logger)
		defer func() {
			if failure != nil {
				held.close()
			}
		}()
	}
	if len(names) == 0 {
		// Identities only: no login, so no grant for the engine to name.
		return held, nil
	}
	deadline := time.Now().Add(d.identityConfig.SetupBudget)
	first, f := d.firstInstanceMint(ctx, deadline, ref, names, logger)
	if f != nil {
		return nil, f
	}

	// The grants the engine's record holds, and nothing the spec says of them.
	use := &providerUse{grants: map[string]provider.Grant{}, asks: map[string]*orkstackv1.IdentityGrant{}}
	for _, g := range first.GetInstanceGrants() {
		use.asks[g.GetName()] = g
	}
	tokens := newInstanceTokens(d, ref, first)
	masker := &collectingMasker{}
	type read struct {
		secret eventsources.SpecSecret
		parsed provider.Parsed
	}
	var reads []read
	for _, s := range granted {
		what := fmt.Sprintf("secret %q", s.Name)
		if _, ok := use.asks[s.Grant]; !ok {
			return nil, instanceFail(eventsources.ReasonGrantNotPermitted, "%s: the engine's answer holds no grant %q", what, s.Grant)
		}
		source, locator, _ := provider.SplitSource(s.Source)
		r := provider.Ref{Kind: provider.KindSecret, Locator: locator}
		if s.Ciphertext != "" {
			raw, err := base64.StdEncoding.Strict().DecodeString(s.Ciphertext)
			if err != nil {
				return nil, instanceFail(eventsources.ReasonSecretUnresolved, "%s: its ciphertext is not standard base64", what)
			}
			r.Ciphertext = raw
		}
		parsed, failure := d.admitReference(use, what, s.Grant, source, r)
		if failure != nil {
			return nil, grantFailure(failure)
		}
		reads = append(reads, read{secret: s, parsed: parsed})
	}
	var creds []provider.CredentialSpec
	for _, c := range spec.Credentials {
		what := fmt.Sprintf("credential %q", c.Name)
		if strings.Contains(c.Path, "#") {
			return nil, instanceFail(eventsources.ReasonCredentialRefused, "%s: its path may not hold a field (#)", what)
		}
		parsed, failure := d.admitReference(use, what, c.Grant, "", provider.Ref{Kind: provider.KindCredential, Locator: c.Path, Params: c.Params})
		if failure != nil {
			return nil, grantFailure(failure)
		}
		policy := provider.RefreshRequired
		if orkstackv1.RefreshPolicy(orkstackv1.RefreshPolicy_value[c.Refresh]) == orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT {
			policy = provider.RefreshBestEffort
		}
		creds = append(creds, provider.CredentialSpec{Name: c.Name, Grant: c.Grant, Ref: parsed, Policy: policy})
	}
	grants := make(map[string]provider.Grant, len(use.grants))
	for name, g := range use.grants {
		g.Token = tokens.source(name)
		grants[name] = g
	}
	var hooks provider.Hooks
	cfg := provider.EngineConfig{
		Attempt: provider.Attempt{Namespace: ref.GetNamespace(), RunID: ref.GetEventSourceId(), TaskID: ref.GetName(),
			Attempt: int(ref.GetAttempt()), Instance: true},
		InstanceMaxTTL: time.Duration(first.GetInstanceMaxTtlSeconds()) * time.Second,
		Grants:         grants, Credentials: creds, Masker: masker, Clock: providerClock{},
		Limiters: d.providerLimiters, RetryMin: d.identityConfig.RetryMin, CallTimeout: d.providerCallTimeout, MaskGrace: d.identityConfig.MaskGrace,
	}
	if len(creds) > 0 {
		cfg.Root = filepath.Join(root, instanceCredentialsDir)
		hooks = held.engineHooks()
	}
	hooks.Logger = logger
	cfg.Hooks = hooks
	engine, err := provider.NewEngine(cfg)
	if err != nil {
		logger.Error("an instance's logins could not be prepared", "error", err)
		return nil, instanceFail(eventsources.ReasonServiceHostStalled, "its logins could not be prepared; the Orker's log says why")
	}
	if len(creds) > 0 {
		// Kept through the instance's life: its stop closes it.
		held.keep(engine, masker, creds)
	} else {
		defer engine.Close()
	}
	budget, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := engine.Open(budget); err != nil {
		return nil, engineFailure(ctx, err)
	}
	for _, r := range reads {
		masker.reading(r.secret.Unmasked)
		v, err := engine.Secret(budget, r.secret.Name, r.secret.Grant, r.parsed)
		if err != nil {
			return nil, engineFailure(ctx, err)
		}
		held.secrets = append(held.secrets, secretValue{name: r.secret.Name, value: v.Bytes, unmasked: r.secret.Unmasked})
	}
	// A secret's own value is masked with the workspace's secrets: only its
	// other forms are kept apart, so none is counted twice.
	for _, v := range masker.collected() {
		if !slices.ContainsFunc(held.secrets, func(sec secretValue) bool { return bytes.Equal(sec.value, v.value) }) {
			held.masked = append(held.masked, v)
		}
	}
	return held, nil
}

// firstInstanceMint asks the engine for a token for each grant, by its
// name alone, until it answers with every grant's provider and principal
// and the instance's ceiling, the setup budget ends, or the engine says this
// Orker may not mint at the source's pool.
func (d *OCIDispatcher) firstInstanceMint(ctx context.Context, deadline time.Time, ref *orkstackv1.InstanceRef, grants []string, logger *slog.Logger) (*orkstackv1.MintAttemptTokensResponse, *instanceFailure) {
	req := &orkstackv1.MintAttemptTokensRequest{Instance: ref, ServiceSpecSha256: ref.GetServiceDigest()}
	for _, g := range grants {
		req.Tokens = append(req.Tokens, &orkstackv1.TokenRequest{Name: identityGrantPrefix + g})
	}
	last := ""
	for n := 1; ; n++ {
		within, cancel := context.WithDeadline(ctx, deadline)
		resp, err := d.identityMint(within, req)
		cancel()
		switch {
		case err == nil && resp.GetInstanceMaxTtlSeconds() <= 0:
			// An engine that names no ceiling cannot bound what this Orker
			// logs in to: never a default; another replica may answer.
			last = "the engine's answer names no instance ceiling (an engine of an older build?)"
		case err == nil:
			return resp, nil
		default:
			ans := mapInstanceMintAnswer(err, true)
			if ans.end {
				return nil, instanceFail(ans.reason, "%s", ans.message)
			}
			last = ans.message
		}
		if ctx.Err() != nil {
			return nil, instanceFail(eventsources.ReasonIdentityUnavailable, "its setup was stopped while it waited for its tokens: %s", last)
		}
		wait := provider.RetryDelay(n, d.identityConfig.RetryMin, rand.Float64())
		if time.Now().Add(wait).After(deadline) {
			return nil, instanceFail(eventsources.ReasonIdentityUnavailable, "no token within %s: %s", d.identityConfig.SetupBudget, last)
		}
		logger.Warn("an instance's first identity tokens were not issued; asking again", "after", wait, "answer", last)
		select {
		case <-ctx.Done():
			return nil, instanceFail(eventsources.ReasonIdentityUnavailable, "its setup was stopped while it waited for its tokens: %s", last)
		case <-time.After(wait):
		}
	}
}

// identityGrantPrefix names a grant's login token in a mint.
const identityGrantPrefix = "grant:"

// instanceTokens hands each grant's login its token: first the one the
// first mint answered, then a fresh mint of its own.
type instanceTokens struct {
	d   *OCIDispatcher
	ref *orkstackv1.InstanceRef

	mu    sync.Mutex
	first map[string]*orkstackv1.IssuedToken
}

func newInstanceTokens(d *OCIDispatcher, ref *orkstackv1.InstanceRef, resp *orkstackv1.MintAttemptTokensResponse) *instanceTokens {
	t := &instanceTokens{d: d, ref: ref, first: map[string]*orkstackv1.IssuedToken{}}
	for _, tok := range resp.GetTokens() {
		if g, ok := strings.CutPrefix(tok.GetName(), identityGrantPrefix); ok {
			t.first[g] = tok
		}
	}
	return t
}

func (t *instanceTokens) source(grant string) provider.TokenSource {
	return func(ctx context.Context) (string, time.Duration, error) {
		t.mu.Lock()
		tok, ok := t.first[grant]
		delete(t.first, grant)
		t.mu.Unlock()
		if !ok {
			resp, err := t.d.identityMint(ctx, &orkstackv1.MintAttemptTokensRequest{Instance: t.ref, ServiceSpecSha256: t.ref.GetServiceDigest(),
				Tokens: []*orkstackv1.TokenRequest{{Name: identityGrantPrefix + grant}}})
			if err != nil {
				// Never a refusal for an instance: the engine is asked again.
				return "", 0, errors.New(mapInstanceMintAnswer(err, false).message)
			}
			for _, issued := range resp.GetTokens() {
				if issued.GetName() == identityGrantPrefix+grant {
					tok = issued
				}
			}
			if tok == nil {
				return "", 0, fmt.Errorf("the engine's answer holds no token for grant %q", grant)
			}
		}
		return tok.GetToken(), time.Duration(tok.GetExpiresInSeconds()) * time.Second, nil
	}
}

// collectingMasker keeps every value the logins hand over to be masked
// during setup, a secret's other forms among them, for the instance's own
// mask: no container runs before that mask has taken them all. A value is
// unmasked only where the secret being read says mask: false.
type collectingMasker struct {
	mu       sync.Mutex
	unmasked bool
	values   []secretValue
	// into, once the instance's mask exists, takes every value from then on
	// (a credential's files, a refreshed login's), and nothing is collected.
	into identityMasker
}

// attach hands the instance's own mask what comes after setup.
func (m *collectingMasker) attach(into identityMasker) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.into = into
}

func (m *collectingMasker) reading(unmasked bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unmasked = unmasked
}

func (m *collectingMasker) Add(holder string, value []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.into != nil {
		return m.into.Add(holder, value)
	}
	m.values = append(m.values, secretValue{name: holder, value: slices.Clone(value), unmasked: m.unmasked})
	return true, nil
}

func (m *collectingMasker) Drop(holder string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.into != nil {
		m.into.Drop(holder)
	}
}

func (m *collectingMasker) collected() []secretValue {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.values)
}

// grantFailure is a reference's check, as an instance's failure.
func grantFailure(f *Failure) *instanceFailure {
	switch f.Reason {
	case identity.ReasonNotAdmitted:
		return &instanceFailure{Reason: eventsources.ReasonGrantNotPermitted, Detail: f.Message}
	case provider.ReasonProviderNotConfigured:
		return &instanceFailure{Reason: eventsources.ReasonServiceHostUnfit, Detail: f.Message}
	case ReasonSecretNotPermitted:
		return &instanceFailure{Reason: eventsources.ReasonSecretNotPermitted, Detail: f.Message}
	}
	return &instanceFailure{Reason: eventsources.ReasonSecretUnresolved, Detail: f.Message}
}

// engineFailure is a login's or a read's failure, as an instance's: the
// provider engine's own reason where an instance's attempt has one, and a
// secret that could not be read otherwise.
func engineFailure(ctx context.Context, err error) *instanceFailure {
	if ctx.Err() != nil {
		return instanceFail(eventsources.ReasonIdentityUnavailable, "its setup was stopped: %v", context.Cause(ctx))
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return instanceFail(eventsources.ReasonIdentityUnavailable, "its logins and secrets were not had within its setup budget")
	}
	var f *provider.Failure
	if errors.As(err, &f) {
		if _, known := eventsources.LookupInstanceEnd(f.Reason); known {
			return instanceFail(f.Reason, "%s", f.Detail)
		}
		return instanceFail(eventsources.ReasonSecretUnresolved, "%s: %s", f.Reason, f.Detail)
	}
	return instanceFail(eventsources.ReasonSecretUnresolved, "its logins could not be prepared: %v", err)
}
