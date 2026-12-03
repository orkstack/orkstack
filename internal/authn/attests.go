package authn

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/task"
)

// Attestor is the closed set of attestors whose own tokens an issuer's may be
// (e63-design.md §3.1): compiled in, as cosign: is, never a plugin.
type Attestor string

// The attestors.
const (
	AttestsKubernetes Attestor = "kubernetes"
	AttestsSPIFFE     Attestor = "spiffe"
)

// The bounds of an attesting issuer: a copied token is worth its life, and a
// retired key the stale bound (§3.3, §3.4).
const (
	MaxAttestingLifetime = time.Hour
	MaxAttestingStale    = 15 * time.Minute
	// MaxAttestingKeySetAge caps how long an attesting issuer's fetched key
	// set is fresh, whatever its Cache-Control says (§3.4).
	MaxAttestingKeySetAge = 15 * time.Minute
)

// podNamespacePattern is a Kubernetes namespace: an RFC 1123 label.
var podNamespacePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// validateAttests checks an issuer's attests:, pod_namespaces: and
// spiffe_id_prefix:, setting them on i, and fails each refusal of §3.3 that
// the issuers document alone can show.
func validateAttests(i *Issuer, d issuerDocument, issURL *url.URL, urlErr error, fail func(string, ...any)) {
	attests := Attestor(d.Attests)
	switch attests {
	case "":
		if len(d.PodNamespaces) > 0 {
			fail("pod_namespaces is for an issuer that attests kubernetes")
		}
		if d.SPIFFEIDPrefix != "" {
			fail("spiffe_id_prefix is for an issuer that attests spiffe")
		}
		return
	case AttestsKubernetes, AttestsSPIFFE:
	default:
		fail("attests %q is not kubernetes or spiffe", d.Attests)
		return
	}
	i.Attests = attests
	if i.Kind != KindService {
		fail("attests: is for a service issuer: an attested credential is an Orker's")
	}
	if d.OrkerIDClaim != "" {
		fail("orker_id_claim is not for an attesting issuer: its kind derives the Orker id")
	}
	if d.MaxLifetime > MaxAttestingLifetime {
		fail("max_lifetime %s is over the %s an attesting issuer's tokens may live", d.MaxLifetime, MaxAttestingLifetime)
	}
	if i.MaxStale > MaxAttestingStale {
		fail("max_stale %s is over the %s an attesting issuer's keys may be served stale", i.MaxStale, MaxAttestingStale)
	}
	if len(d.Audiences) != 1 {
		fail("an attesting issuer names exactly one audience, the Orkers' own; this one names %d", len(d.Audiences))
	} else if u, err := url.Parse(d.Audiences[0]); err == nil && u.Host != "" && defaultClusterIssuer(u.Hostname()) {
		fail("audience %q is the cluster's API server's: every pod's default token carries it", d.Audiences[0])
	}
	switch attests {
	case AttestsKubernetes:
		if d.SPIFFEIDPrefix != "" {
			fail("spiffe_id_prefix is for an issuer that attests spiffe")
		}
		if len(d.PodNamespaces) == 0 {
			fail("pod_namespaces is required: a cluster's issuer authenticates every pod of the cluster")
		}
		for _, ns := range d.PodNamespaces {
			if !podNamespacePattern.MatchString(ns) {
				fail("pod_namespaces lists %q, which is not a Kubernetes namespace", ns)
			}
		}
		i.PodNamespaces = slices.Clone(d.PodNamespaces)
		if urlErr != nil || issURL.Scheme != "https" || issURL.Host == "" {
			fail("an issuer that attests kubernetes is an https URL, the cluster's own --service-account-issuer")
		} else if defaultClusterIssuer(issURL.Hostname()) {
			fail("issuer %q is the cluster's default issuer, which every kind, k3s or kubeadm cluster shares: set the cluster's own --service-account-issuer", d.Issuer)
		}
	case AttestsSPIFFE:
		if len(d.PodNamespaces) > 0 {
			fail("pod_namespaces is for an issuer that attests kubernetes")
		}
		if d.SPIFFEIDPrefix == "" {
			fail("spiffe_id_prefix is required: the SPIFFE IDs this issuer's Orkers hold")
		} else if err := checkSPIFFEIDPrefix(d.SPIFFEIDPrefix); err != nil {
			fail("spiffe_id_prefix %q: %v", d.SPIFFEIDPrefix, err)
		}
		i.SPIFFEIDPrefix = d.SPIFFEIDPrefix
	}
}

// defaultClusterIssuer reports a host that is no cluster's own issuer: one
// with no dot, or the default Service's name in any spelling.
func defaultClusterIssuer(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	return !strings.Contains(host, ".") || host == "kubernetes.default.svc" || strings.HasSuffix(host, ".svc") ||
		strings.HasPrefix(host, "kubernetes.default.svc.")
}

// spiffeTrustDomainPattern and spiffeSegmentPattern are the SPIFFE ID rules
// (the SPIFFE ID specification §2.1, §2.2).
var (
	spiffeTrustDomainPattern = regexp.MustCompile(`^[a-z0-9._-]+$`)
	spiffeSegmentPattern     = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// maxSPIFFEIDBytes bounds a SPIFFE ID (the specification's 2048).
const maxSPIFFEIDBytes = 2048

// parseSPIFFEID returns a SPIFFE ID's trust domain and path, by the SPIFFE ID
// rules: no empty, "." or ".." segment, and only the allowed characters.
// prefix says the ID may end with "/", as a prefix does.
func parseSPIFFEID(id string, prefix bool) (trustDomain, path string, err error) {
	if len(id) > maxSPIFFEIDBytes {
		return "", "", fmt.Errorf("a SPIFFE ID is at most %d bytes", maxSPIFFEIDBytes)
	}
	rest, ok := strings.CutPrefix(id, "spiffe://")
	if !ok {
		return "", "", errors.New("not a SPIFFE ID: it does not begin spiffe://")
	}
	trustDomain, path, _ = strings.Cut(rest, "/")
	if !spiffeTrustDomainPattern.MatchString(trustDomain) {
		return "", "", fmt.Errorf("not a SPIFFE ID: trust domain %q is not lowercase letters, digits, \".\", \"-\" and \"_\"", trustDomain)
	}
	segments := strings.Split(path, "/")
	if prefix {
		segments = segments[:len(segments)-1]
	}
	for _, s := range segments {
		if s == "." || s == ".." || !spiffeSegmentPattern.MatchString(s) {
			return "", "", fmt.Errorf("not a SPIFFE ID: path segment %q", s)
		}
	}
	return trustDomain, "/" + path, nil
}

// checkSPIFFEIDPrefix holds a spiffe_id_prefix to the SPIFFE ID rules, a
// path, a trailing "/", and no OrkStack task's path (§2.2).
func checkSPIFFEIDPrefix(prefix string) error {
	if !strings.HasSuffix(prefix, "/") {
		return errors.New("a prefix must end with /, so it never matches a longer name")
	}
	_, path, err := parseSPIFFEID(prefix, true)
	if err != nil {
		return err
	}
	switch {
	case path == "/":
		return errors.New("a prefix names a path under the trust domain, not the whole domain")
	case path == "/ork/" || strings.HasPrefix(path, "/ork/"):
		return errors.New("a prefix under /ork/ is OrkStack's task identities' path")
	}
	return nil
}

// AttestingContext is what the refusals of §3.3 that read another setting
// read: auth.public_url, identity.spiffe.trust_domain and every static
// credential's Orker id (the service accounts of auth.orkers).
type AttestingContext struct {
	PublicURL      string
	TrustDomain    string
	StaticOrkerIDs []string
}

// CheckAttesting fails each refusal of §3.3 that reads another setting: an
// attesting issuer's audience that is auth.public_url, a SPIFFE prefix in task
// identity's own trust domain, and a static Orker id that begins with an
// attesting entry's name and "/".
func CheckAttesting(set Issuers, c AttestingContext) error {
	var errs []error
	for _, name := range set.Names() {
		i, _ := set.ByName(name)
		if i.Attests == "" {
			continue
		}
		fail := func(format string, args ...any) {
			errs = append(errs, fmt.Errorf("%s: issuer %q: %s", IssuersSetting, name, fmt.Sprintf(format, args...)))
		}
		if c.PublicURL != "" && slices.Contains(i.Audiences, c.PublicURL) {
			fail("its audience is auth.public_url, the audience of every other credential: an attestation is minted for the Orkers' audience alone")
		}
		if i.Attests == AttestsSPIFFE && c.TrustDomain != "" {
			if td, _, err := parseSPIFFEID(i.SPIFFEIDPrefix, true); err == nil && td == c.TrustDomain {
				fail("spiffe_id_prefix is in identity.spiffe.trust_domain %q, task identity's own", c.TrustDomain)
			}
		}
		for _, id := range c.StaticOrkerIDs {
			if strings.HasPrefix(id, name+"/") {
				fail("the static Orker id %q begins %q, the attested Orkers' ids: no static Orker shares an attested one's control channel", id, name+"/")
			}
		}
	}
	return errors.Join(errs...)
}

// attest holds a verified token of an attesting issuer to its kind's row of
// §3.3 and sets the attested principal's ids on p: a pod's own principal
// (`service:<entry>:<sub>#<pod uid>`) and Orker id
// (`<entry>/<namespace>/<pod>/<uid>`), or an SVID's principal and the Orker
// id of its path under the prefix. A token that does not attest has no other
// use at that issuer, so it is refused.
func attest(i *Issuer, c *jwt.Claims, p *Principal) error {
	if len(c.Audience) != 1 || c.Audience[0] != i.Audiences[0] {
		return fmt.Errorf("%w: an attested token carries exactly one audience, %q", ErrClaims, i.Audiences[0])
	}
	switch i.Attests {
	case AttestsKubernetes:
		ns, okNS := single(c, "kubernetes.io", "namespace")
		name, okName := single(c, "kubernetes.io", "pod", "name")
		uid, okUID := single(c, "kubernetes.io", "pod", "uid")
		if !okNS || !okName || !okUID {
			return fmt.Errorf("%w: the token is bound to no pod (kubernetes.io.pod.name and .uid, and kubernetes.io.namespace)", ErrClaims)
		}
		if !slices.Contains(i.PodNamespaces, ns) {
			return fmt.Errorf("%w: the pod's namespace %q is not in the issuer's pod_namespaces", ErrClaims, ns)
		}
		if !strings.HasPrefix(c.Subject, "system:serviceaccount:"+ns+":") {
			return fmt.Errorf("%w: sub %q is not a service account of the pod's namespace %q", ErrClaims, c.Subject, ns)
		}
		p.ID = ServiceID(i.Name, c.Subject) + "#" + uid
		p.OrkerID = i.Name + "/" + ns + "/" + name + "/" + uid
		p.AttestedToken.PodNamespace = ns
	case AttestsSPIFFE:
		if _, _, err := parseSPIFFEID(c.Subject, false); err != nil {
			return fmt.Errorf("%w: sub is no SPIFFE ID: %v", ErrClaims, err)
		}
		under, ok := strings.CutPrefix(c.Subject, i.SPIFFEIDPrefix)
		if !ok || under == "" {
			return fmt.Errorf("%w: the SPIFFE ID is not under the issuer's spiffe_id_prefix", ErrClaims)
		}
		p.OrkerID = i.Name + "/" + under
	}
	if err := checkID(p.ID); err != nil {
		return fmt.Errorf("%w: %v", ErrClaims, err)
	}
	if err := task.ValidOrkerID(p.OrkerID); err != nil {
		return fmt.Errorf("%w: the derived Orker id: %v", ErrClaims, err)
	}
	p.Attestor, p.attestedSub = i.Attests, c.Subject
	p.AttestedToken.Issuer, p.AttestedToken.Audience, p.AttestedToken.Life = i.Issuer, c.Audience[0], c.Expiry.Sub(c.IssuedAt)
	return nil
}

// AttestedSubjects are auth.orkers' attested: subjects, by the attesting
// issuer they name: a token of that issuer is a principal only when its sub
// matches one of them (§3.3).
type AttestedSubjects map[string][]authz.Selector

// CompileAttested holds each attested: entry of auth.orkers to §4.1's boot
// refusals, naming the entry, and returns the subjects by issuer.
func CompileAttested(entries []authz.OrkerEntry, set Issuers) (AttestedSubjects, error) {
	out := AttestedSubjects{}
	var errs []error
	for n, e := range entries {
		fail := func(format string, args ...any) {
			errs = append(errs, fmt.Errorf("auth.orkers[%d]: attested: %s", n, fmt.Sprintf(format, args...)))
		}
		if e.Attested == "" {
			// An attesting issuer's Orkers are bound as attested, never by an
			// entry that would grant them orker_ids: any or outlive E63b's rule.
			if sel, err := authz.ParseSubject(e.Subject); err == nil {
				if name, isClaims := sel.ClaimsOf(); isClaims {
					if i, found := set.ByName(name); found && i.Attests != "" {
						fail("the subject %q is of issuer %q, which attests %s: bind it with attested: %s", e.Subject, name, i.Attests, i.Attests)
					}
				}
			}
			continue
		}
		kind := Attestor(e.Attested)
		if kind != AttestsKubernetes && kind != AttestsSPIFFE {
			fail("%q is not kubernetes or spiffe", e.Attested)
			continue
		}
		if e.OrkerIDsAny {
			fail("an attested credential names its Orker, so orker_ids: any does not apply")
		}
		if !slices.ContainsFunc(set.Names(), func(name string) bool { i, _ := set.ByName(name); return i.Attests == kind }) {
			fail("no auth.issuers entry attests %s", kind)
			continue
		}
		parse := authz.ParseSubject
		if kind == AttestsSPIFFE {
			parse = authz.ParseAttestedSubject // bound below: under the prefix, at a path boundary
		}
		sel, err := parse(e.Subject)
		if err != nil {
			fail("%v", err)
			continue
		}
		name, isClaims := sel.ClaimsOf()
		i, found := set.ByName(name)
		if !isClaims || !found || i.Attests != kind {
			fail("the subject %q is not claims:<an issuer that attests %s>:sub=…; %q does not attest %s", e.Subject, kind, name, kind)
			continue
		}
		sub, wildcard, ok := sel.ClaimPattern("sub")
		if !ok {
			fail("the subject %q selects on no sub=", e.Subject)
			continue
		}
		switch kind {
		case AttestsKubernetes:
			rest, isSA := strings.CutPrefix(sub, "system:serviceaccount:")
			ns, _, fixed := strings.Cut(rest, ":")
			switch {
			case !isSA:
				fail("sub %q is not a service account's, system:serviceaccount:<namespace>:<name>", sub)
				continue
			case !fixed:
				fail("sub %q does not fix its namespace (system:serviceaccount:<namespace>:), so it could span pod namespaces", sub)
				continue
			case !slices.Contains(i.PodNamespaces, ns):
				fail("sub %q is of namespace %q, not one of issuer %q's pod_namespaces", sub, ns, name)
				continue
			}
		case AttestsSPIFFE:
			if err := checkAttestedSPIFFE(sub, wildcard, i.SPIFFEIDPrefix); err != nil {
				fail("sub %q of issuer %q: %v", sub, name, err)
				continue
			}
		}
		out[name] = append(out[name], sel)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return out, nil
}

// checkAttestedSPIFFE holds an attested: spiffe entry's sub to its issuer's
// prefix: under it, with at least one non-empty segment beyond it, and, when
// it ends in `*`, with its literal part ending at a path boundary, so
// …/main/* never selects …/mainx/….
func checkAttestedSPIFFE(literal string, wildcard bool, prefix string) error {
	under, ok := strings.CutPrefix(literal, prefix)
	if !ok {
		return fmt.Errorf("not under the spiffe_id_prefix %q", prefix)
	}
	if wildcard && under != "" && !strings.HasSuffix(under, "/") {
		return fmt.Errorf("its `*` does not follow a path boundary (%q ends in no /), so it would also select a sibling path", literal)
	}
	path := strings.TrimSuffix(under, "/")
	if path == "" || slices.Contains(strings.Split(path, "/"), "") {
		return fmt.Errorf("it names no non-empty path segment beyond the spiffe_id_prefix %q", prefix)
	}
	if _, _, err := parseSPIFFEID(literal, wildcard); err != nil {
		return fmt.Errorf("a path segment: %w", err)
	}
	return nil
}

// matchAttested refuses an attested principal whose sub matches no attested:
// entry naming its issuer.
func matchAttested(subjects AttestedSubjects, p *Principal) error {
	s := &authz.Subject{ID: p.ID, Kind: string(KindService), Issuer: p.Issuer, Claims: p.Claims, AttestedSub: p.attestedSub}
	for _, sel := range subjects[p.Issuer] {
		if sel.Matches(s) {
			return nil
		}
	}
	return fmt.Errorf("%w: sub %q matches no attested: entry of auth.orkers naming issuer %q", ErrClaims, p.attestedSub, p.Issuer)
}

// AttestingEntryOf returns the attesting issuer whose Orker ids orkerID's
// form is: it begins with that entry's name and "/".
func (s Issuers) AttestingEntryOf(orkerID string) (string, bool) {
	entry, _, ok := strings.Cut(orkerID, "/")
	if !ok {
		return "", false
	}
	i, found := s.byName[entry]
	return entry, found && i.Attests != ""
}
