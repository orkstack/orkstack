package authn

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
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
