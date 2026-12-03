package vault

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/orkstack/orkstack/internal/provider"
)

// The engines that issue on a write (providers.md §8.3, O13). The set is
// closed: a fourth kind is a change to this package. Which mount is which is
// configuration (write_mounts), never guessed.
//
// golang.org/x/crypto/ssh makes and reads the SSH key pair and certificate:
// the OpenSSH formats are its, and the standard library has none.
type writeKind string

const (
	kindPKI        writeKind = "pki"
	kindSSH        writeKind = "ssh"
	kindKubernetes writeKind = "kubernetes"
)

// verbs is the one path segment each kind is written at:
// <mount>/<verb>/<role>.
var verbs = map[writeKind]string{kindPKI: "issue", kindSSH: "sign", kindKubernetes: "creds"}

// The keys a task may set, by kind. Every other key is refused when the
// Orkflow is created; the provider's own keys (a format, the public key) are
// never among them.
var (
	pkiKeys        = []string{"alt_names", "common_name", "exclude_cn_from_sans", "ip_sans", "not_after", "other_sans", "ttl", "uri_sans", "user_ids"}
	sshKeys        = []string{"cert_type", "critical_options", "extensions", "key_id", "ttl", "valid_principals"}
	kubernetesKeys = []string{"audiences", "cluster_role_binding", "kubernetes_namespace", "ttl"}
)

var writeKeys = map[writeKind][]string{kindPKI: pkiKeys, kindSSH: sshKeys, kindKubernetes: kubernetesKeys}

// The bounds of max_issue_ttl: the longest a certificate or lease issued on a
// write may live before it is refused.
const (
	defaultMaxIssueTTL = 24 * time.Hour
	minMaxIssueTTL     = time.Minute
	maxMaxIssueTTL     = provider.MaxLifetime
)

// issueSlack is what an issue may outlive max_issue_ttl by and still be
// taken: Vault counts a life from its own clock, a moment after the request
// was sent, and the two clocks may differ by a little.
const issueSlack = time.Minute

// readWriteMounts reads write_mounts: each a mount as validMount has it,
// none inside another, none a KV version 2 mount or inside one, none under
// Vault's own sys/ or auth/, each of one of the three kinds.
func (p *vaultProvider) readWriteMounts(c *provider.Config) {
	m, ok := c.StringMap("write_mounts")
	if !ok {
		return
	}
	p.writeMounts = make(map[string]writeKind, len(m))
	for _, mount := range slices.Sorted(maps.Keys(m)) {
		kind := writeKind(m[mount])
		if _, ok := verbs[kind]; !ok {
			c.Errorf("write_mounts", "%q is of kind %q; a kind is pki, ssh or kubernetes", mount, m[mount])
			continue
		}
		if err := validMount(mount); err != nil {
			c.Errorf("write_mounts", "%v", err)
			continue
		}
		if mount == "sys" || mount == "auth" || strings.HasPrefix(mount, "sys/") || strings.HasPrefix(mount, "auth/") {
			c.Errorf("write_mounts", "%q is Vault's own, not a secrets engine", mount)
			continue
		}
		for _, other := range append(slices.Collect(maps.Keys(p.writeMounts)), p.kv2Mounts...) {
			if nested(mount, other) {
				c.Errorf("write_mounts", "%q and %q are one mount or one inside the other", other, mount)
			}
		}
		p.writeMounts[mount] = kind
	}
}

// nested reports whether a and b are one mount or one is inside the other.
func nested(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// writeMount is the write mount path is under, with its kind.
func (p *vaultProvider) writeMount(path string) (string, writeKind, bool) {
	for mount, kind := range p.writeMounts {
		if strings.HasPrefix(path, mount+"/") || path == mount {
			return mount, kind, true
		}
	}
	return "", "", false
}

// parseWrite checks a reference under a write mount: a credential, at its
// kind's one path, with only its kind's keys.
func parseWrite(ref provider.Ref, d detail, mount string, kind writeKind) (provider.Parsed, error) {
	verb := verbs[kind]
	switch {
	case ref.Kind != provider.KindCredential:
		return provider.Parsed{}, fmt.Errorf("path %q is under the %s write mount %q, which is written and never read: name it as a credential", d.path, kind, mount)
	case d.field != "":
		return provider.Parsed{}, fmt.Errorf("a credential's path %q names a field", ref.Locator)
	}
	role, ok := strings.CutPrefix(d.path, mount+"/"+verb+"/")
	if !ok || role == "" || strings.Contains(role, "/") {
		return provider.Parsed{}, fmt.Errorf("path %q is under the %s write mount %q, whose credentials are at %s/%s/<role>", d.path, kind, mount, mount, verb)
	}
	if err := provider.ValidParams(ref.Params, writeKeys[kind]); err != nil {
		return provider.Parsed{}, err
	}
	d.write, d.mount, d.role = kind, mount, role
	return provider.Parsed{Ref: ref, Detail: d}, nil
}

// issued is a certificate the session issued, for revoke_issued: one that
// has expired is not revoked.
type issued struct {
	mount, serial string
	notAfter      time.Time
}

// pkiHandle and sshHandle mark a bundle that is issued again, never renewed.
type (
	pkiHandle struct{}
	sshHandle struct{}
)

// write issues a credential on a write (§8.3).
func (s *session) write(ctx context.Context, ref provider.Parsed, d detail) (provider.Bundle, error) {
	in := make(map[string]string, len(ref.Ref.Params)+2)
	maps.Copy(in, ref.Ref.Params)
	switch d.write {
	case kindPKI:
		in["format"], in["private_key_format"] = "pem", "pkcs8"
		return s.issuePKI(ctx, d, in)
	case kindSSH:
		return s.signSSH(ctx, d, in)
	case kindKubernetes:
		return s.kubernetesCreds(ctx, d, in)
	}
	return provider.Bundle{}, failed(provider.Invalid, opIssue, "reference", nil)
}

// lifeOver is the refusal of an issue that outlives max_issue_ttl, with both
// numbers and the role, so the operator sets the role's max_ttl.
func (s *session) lifeOver(d detail, life time.Duration) error {
	return failed(provider.Refused, opIssue, fmt.Sprintf("issue-ttl-%s-over-%s-role-%s", life.Round(time.Second), s.p.maxIssueTTL, d.role), nil)
}

// tooLong reports whether life outlives max_issue_ttl.
func (s *session) tooLong(life time.Duration) bool { return life > s.p.maxIssueTTL+issueSlack }

// shortLived is the refusal of an issue too short to be a bundle: the role's
// ttl is under what a credential must live.
func shortLived(d detail, life time.Duration) error {
	return failed(provider.Refused, opIssue, fmt.Sprintf("issue-ttl-%s-under-%s-role-%s", life.Round(time.Second), provider.MinBundleLifetime, d.role), nil)
}

type pkiData struct {
	Certificate string         `json:"certificate"`
	IssuingCA   string         `json:"issuing_ca"`
	CAChain     []string       `json:"ca_chain"`
	PrivateKey  string         `json:"private_key"`
	Serial      string         `json:"serial_number"`
	Rest        jsontext.Value `json:",unknown"`
}

// issuePKI is POST <mount>/issue/<role>. The certificate's own expiry is its
// life; one over the bound is revoked where the login may, and otherwise its
// serial is logged so an operator can.
func (s *session) issuePKI(ctx context.Context, d detail, in map[string]string) (provider.Bundle, error) {
	body, err := s.as(ctx, opIssue, http.MethodPost, d.path, in)
	if err != nil {
		return provider.Bundle{}, err
	}
	// A life is counted from when the answer came, never from when it was
	// asked: the call's own time is never added to it.
	got := s.p.now()
	a, err := readAnswer(opIssue, body)
	if err != nil {
		return provider.Bundle{}, err
	}
	var data pkiData
	if a.Data.Kind() != '{' || json.Unmarshal(a.Data, &data) != nil {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	cert, err := certificateOf(data.Certificate)
	if err != nil {
		// Nothing Vault said can be trusted to name what it issued, so
		// nothing is revoked by it: a short role ttl is what bounds it.
		s.unrevoked(kindPKI)
		slog.Error("vault answered an issue with no certificate that can be read; whatever it issued is not revoked", "provider", s.p.name, "mount", d.mount, "role", d.role)
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	// Only the certificate's own serial is ever revoked or handed over: the
	// answer's is checked against it, never used in its place.
	serial := serialOf(cert)
	if data.Serial != "" && !sameSerial(data.Serial, serial) {
		s.revokeSerial(ctx, d, serial, "its answer named another serial")
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	key, keyOK := keyOf(data.PrivateKey, cert)
	chain, chainOK := certificatesOf(data.CAChain)
	issuing, issuingOK := certificatesOf(nonEmpty(data.IssuingCA))
	if !keyOK || !chainOK || !issuingOK {
		s.revokeSerial(ctx, d, serial, "its key or its CA was not one")
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	life := cert.NotAfter.Sub(got)
	if s.tooLong(life) {
		s.revokeSerial(ctx, d, serial, "it outlives max_issue_ttl")
		return provider.Bundle{}, s.lifeOver(d, life)
	}
	if life < provider.MinBundleLifetime {
		s.revokeSerial(ctx, d, serial, "it is too short to be used")
		return provider.Bundle{}, shortLived(d, life)
	}
	// What is handed over is written again from what was parsed, so nothing
	// Vault put around a PEM block reaches a file that is not masked.
	leaf := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	files := map[string][]byte{
		"private_key.pem": []byte(key),
		"certificate.pem": []byte(leaf),
		"bundle.pem":      []byte(key + leaf + chain),
		"serial_number":   []byte(serial + "\n"),
		wholeFile:         slices.Clone(a.Data),
	}
	plain := map[string]bool{"certificate.pem": true, "serial_number": true}
	if issuing != "" {
		files["issuing_ca.pem"], plain["issuing_ca.pem"] = []byte(issuing), true
	}
	if chain != "" {
		files["ca_chain.pem"], plain["ca_chain.pem"] = []byte(chain), true
	}
	if s.p.revokeIssued {
		s.mu.Lock()
		closed := s.closed || s.certsTaken
		if !closed {
			s.issued = slices.DeleteFunc(s.issued, func(c issued) bool { return !c.notAfter.After(got) })
			s.issued = append(s.issued, issued{mount: d.mount, serial: serial, notAfter: cert.NotAfter})
		}
		s.mu.Unlock()
		if closed {
			// The close revoked what it knew of before this answer came: this
			// one is revoked here, or logged by its serial.
			s.revokeSerial(ctx, d, serial, "its session closed while it was issued")
			return provider.Bundle{}, failed(provider.Unavailable, opIssue, "closed", nil)
		}
	}
	// Vault's own spelling of the key is in secret.json, and may differ from
	// the one written again: both are certainly secret.
	secrets := [][]byte{[]byte(key)}
	if original := strings.TrimSpace(data.PrivateKey); original != strings.TrimSpace(key) {
		secrets = append(secrets, []byte(original))
	}
	return provider.Bundle{Files: files, Plain: plain, Secrets: secrets,
		Lifetime: min(life, provider.MaxLifetime), Handle: pkiHandle{}}, nil
}

// certificateOf is the one certificate a PEM value holds.
func certificateOf(v string) (*x509.Certificate, error) {
	v = strings.TrimSpace(v)
	block, rest := pem.Decode([]byte(v))
	if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 || !strings.HasPrefix(v, "-----BEGIN ") {
		return nil, fmt.Errorf("not one PEM certificate")
	}
	return x509.ParseCertificate(block.Bytes)
}

// keyOf is v written again as one PKCS #8 private key, ok when it is one and
// its public half is the one cert certifies.
func keyOf(v string, cert *x509.Certificate) (string, bool) {
	v = strings.TrimSpace(v)
	block, rest := pem.Decode([]byte(v))
	if block == nil || block.Type != "PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 || !strings.HasPrefix(v, "-----BEGIN ") {
		return "", false
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return "", false
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return "", false // an X25519 key, say: no certificate Vault issues is of one
	}
	pub, ok := signer.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !pub.Equal(cert.PublicKey) {
		return "", false
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: block.Bytes})), true
}

// certificatesOf is each value, one PEM certificate, written again and
// joined; ok is false when one is not.
func certificatesOf(values []string) (string, bool) {
	var out strings.Builder
	for _, v := range values {
		cert, err := certificateOf(v)
		if err != nil {
			return "", false
		}
		out.Write(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	}
	return out.String(), true
}

func nonEmpty(v string) []string {
	if v == "" {
		return nil
	}
	return []string{v}
}

// sameSerial reports whether a serial Vault wrote is serial, in either case,
// with or without its colons.
func sameSerial(written, serial string) bool {
	norm := func(v string) string { return strings.ToLower(strings.ReplaceAll(strings.TrimSpace(v), ":", "")) }
	return len(written) <= 256 && norm(written) == norm(serial)
}

type revokeRequest struct {
	SerialNumber string `json:"serial_number"`
}

// revokeSerial revokes a certificate this session will not hand over, on a
// time of its own. One it could not revoke is logged by its serial, which is
// not secret, so an operator can.
func (s *session) revokeSerial(ctx context.Context, d detail, serial, why string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), provider.CloseTimeout)
	defer cancel()
	if err := s.revokeIssued(ctx, issued{mount: d.mount, serial: serial}); err != nil {
		s.unrevoked(kindPKI)
		slog.Error("a vault certificate could not be revoked; revoke it by its serial", "provider", s.p.name, "why", why, "mount", d.mount, "serial", serial, "error", err)
	}
}

// revokeIssued revokes one certificate, trying again while ctx lasts and
// Vault does not answer: a refusal will not change.
func (s *session) revokeIssued(ctx context.Context, c issued) error {
	var err error
	for try := range revokeTries {
		if try > 0 {
			select {
			case <-ctx.Done():
				return err
			case <-time.After(revokePause):
			}
		}
		_, err = s.as(ctx, opClose, http.MethodPost, c.mount+"/revoke", revokeRequest{SerialNumber: c.serial})
		// A closed session has no login left to try again with.
		if err == nil || ctx.Err() != nil || provider.ClassOf(err) != provider.Unavailable || is(err, "closed") {
			return err
		}
	}
	return err
}

// serialOf is a certificate's serial number as Vault writes it: lowercase
// hexadecimal bytes joined by colons.
func serialOf(cert *x509.Certificate) string {
	b := cert.SerialNumber.Bytes()
	if len(b) == 0 {
		b = []byte{0}
	}
	parts := make([]string, len(b))
	for i, x := range b {
		parts[i] = fmt.Sprintf("%02x", x)
	}
	return strings.Join(parts, ":")
}

type sshData struct {
	SignedKey string `json:"signed_key"`
	Serial    string `json:"serial_number"`
}

// The files of an SSH sign.
const (
	sshKeyFile  = "id_ed25519"
	sshPubFile  = "id_ed25519.pub"
	sshCertFile = "id_ed25519-cert.pub"
)

// signSSH makes a key pair for this sign alone, in memory, and has Vault sign
// its public half: POST <mount>/sign/<role>. The certificate's "valid before"
// is its life. Vault cannot revoke an SSH certificate, so one over the bound
// is logged by its serial.
func (s *session) signSSH(ctx context.Context, d detail, in map[string]string) (provider.Bundle, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "key-pair", err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "key-pair", err)
	}
	block, err := ssh.MarshalPrivateKey(priv, "")
	if err != nil {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "key-pair", err)
	}
	authorized := ssh.MarshalAuthorizedKey(sshPub)
	in["public_key"] = strings.TrimSpace(string(authorized))
	body, err := s.as(ctx, opIssue, http.MethodPost, d.path, in)
	if err != nil {
		return provider.Bundle{}, err
	}
	got := s.p.now()
	a, err := readAnswer(opIssue, body)
	if err != nil {
		return provider.Bundle{}, err
	}
	var data sshData
	if a.Data.Kind() != '{' || json.Unmarshal(a.Data, &data) != nil {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	key, _, _, rest, err := ssh.ParseAuthorizedKey([]byte(data.SignedKey))
	cert, ok := key.(*ssh.Certificate)
	if err != nil || !ok || len(bytes.TrimSpace(rest)) != 0 || !bytes.Equal(cert.Key.Marshal(), sshPub.Marshal()) {
		if data.SignedKey != "" || data.Serial != "" {
			// Vault may have signed something that cannot be revoked. Its
			// serial is not one this Orker can read, so none is logged.
			s.unrevoked(kindSSH)
			slog.Error("vault answered a sign with a certificate that cannot be used; vault cannot revoke it", "provider", s.p.name, "mount", d.mount, "role", d.role)
		}
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	if cert.ValidBefore == ssh.CertTimeInfinity || cert.ValidBefore > 1<<62 {
		s.unrevoked(kindSSH)
		slog.Error("vault signed an ssh certificate that never expires; it is not used, and vault cannot revoke it", "provider", s.p.name, "mount", d.mount, "serial", sshSerial(cert))
		return provider.Bundle{}, failed(provider.Refused, opIssue, "issue-never-expires-role-"+d.role, nil)
	}
	life := time.Unix(int64(cert.ValidBefore), 0).Sub(got)
	if s.tooLong(life) {
		s.unrevoked(kindSSH)
		slog.Error("vault signed an ssh certificate that outlives max_issue_ttl; it is not used, and vault cannot revoke it", "provider", s.p.name, "mount", d.mount, "serial", sshSerial(cert))
		return provider.Bundle{}, s.lifeOver(d, life)
	}
	if life < provider.MinBundleLifetime {
		return provider.Bundle{}, shortLived(d, life)
	}
	private := pem.EncodeToMemory(block)
	return provider.Bundle{
		Files: map[string][]byte{
			sshKeyFile:  private,
			sshPubFile:  authorized,
			sshCertFile: ssh.MarshalAuthorizedKey(cert),
			wholeFile:   slices.Clone(a.Data),
		},
		Plain:    map[string]bool{sshPubFile: true, sshCertFile: true},
		Secrets:  [][]byte{private},
		Lifetime: min(life, provider.MaxLifetime),
		Handle:   sshHandle{},
	}, nil
}

type kubernetesData struct {
	Token     string `json:"service_account_token"`
	Name      string `json:"service_account_name"`
	Namespace string `json:"service_account_namespace"`
}

// kubernetesCreds is POST <mount>/creds/<role>: a leased token, renewed as
// any lease and revoked with the login. One whose lease outlives the bound is
// refused; it dies with the login.
func (s *session) kubernetesCreds(ctx context.Context, d detail, in map[string]string) (provider.Bundle, error) {
	// A lease's life is counted from when it was asked for, as every lease of
	// this package is: Vault counts it from then or later.
	sent := s.p.now()
	body, err := s.as(ctx, opIssue, http.MethodPost, d.path, in)
	if err != nil {
		return provider.Bundle{}, err
	}
	a, err := readAnswer(opIssue, body)
	if err != nil {
		return provider.Bundle{}, err
	}
	var data kubernetesData
	if a.Data.Kind() != '{' || json.Unmarshal(a.Data, &data) != nil || data.Token == "" || data.Name == "" || data.Namespace == "" {
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	life, ok := seconds(a.LeaseDuration)
	if a.LeaseID == "" || !ok {
		slog.Error("vault issued a kubernetes token with no lease; it is not used, and is Vault's to end", "provider", s.p.name, "mount", d.mount, "role", d.role)
		return provider.Bundle{}, failed(provider.Invalid, opIssue, "no-lease", nil)
	}
	if !leaseOf(a.LeaseID, d) {
		// A lease of another path is never revoked or renewed by this
		// session: it could be anyone's.
		s.unrevoked(kindKubernetes)
		slog.Error("vault issued a kubernetes token under a lease of another path; it is not used, and ends with the attempt's login", "provider", s.p.name, "mount", d.mount, "role", d.role)
		return provider.Bundle{}, failed(provider.Unavailable, opIssue, "malformed-answer", nil)
	}
	if s.tooLong(life) {
		s.revokeLease(ctx, d, a.LeaseID, "it outlives max_issue_ttl")
		return provider.Bundle{}, s.lifeOver(d, life)
	}
	if life < provider.MinBundleLifetime {
		s.revokeLease(ctx, d, a.LeaseID, "it is too short to be used")
		return provider.Bundle{}, &shortLease{life: life}
	}
	life = min(life, provider.MaxLifetime)
	return provider.Bundle{
		Files: map[string][]byte{
			tokenFile:                   []byte(data.Token),
			"service_account_name":      []byte(data.Name),
			"service_account_namespace": []byte(data.Namespace),
			wholeFile:                   slices.Clone(a.Data),
		},
		Plain:    map[string]bool{"service_account_name": true, "service_account_namespace": true},
		Secrets:  [][]byte{[]byte(data.Token)},
		Lifetime: life,
		Handle:   lease{id: a.LeaseID, renewable: a.Renewable, first: life, got: sent, life: life},
	}, nil
}

// WriteMount is one mount of write_mounts as an operator is shown it: its
// path and its kind's word (pki, ssh or kubernetes).
type WriteMount struct {
	Mount string
	Kind  string
}

// WriteMounts are the provider's write mounts, sorted by mount. A caller
// that holds a provider.Provider asks for them through
// interface{ WriteMounts() []vault.WriteMount }.
func (p *vaultProvider) WriteMounts() []WriteMount {
	out := make([]WriteMount, 0, len(p.writeMounts))
	for _, mount := range slices.Sorted(maps.Keys(p.writeMounts)) {
		out = append(out, WriteMount{Mount: mount, Kind: string(p.writeMounts[mount])})
	}
	return out
}

// unrevoked counts one certificate the session should have revoked and could
// not, or that Vault cannot revoke (ork.provider.unrevoked).
func (s *session) unrevoked(kind writeKind) {
	if s.who.Unrevoked != nil {
		s.who.Unrevoked(string(kind))
	}
}

type leaseRevokeRequest struct {
	LeaseID string `json:"lease_id"`
}

// revokeLease revokes a lease this session will not hand over, on a time of
// its own, where the login may; otherwise it ends with the login, and is
// logged by its lease id and counted, since a token Vault issued for an
// existing service account outlives its lease.
func (s *session) revokeLease(ctx context.Context, d detail, id, why string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), provider.CloseTimeout)
	defer cancel()
	if _, err := s.as(ctx, opClose, http.MethodPut, "sys/leases/revoke", leaseRevokeRequest{LeaseID: id}); err != nil {
		s.unrevoked(kindKubernetes)
		slog.Error("a vault lease could not be revoked; it ends with the attempt's login, or revoke it by its lease id", "provider", s.p.name, "why", why, "mount", d.mount, "lease_id", id, "error", err)
	}
}

// leaseOf reports whether id is a lease of the path d was written at, as
// Vault names one: <mount>/creds/<role>/<id>, of the locator's characters.
func leaseOf(id string, d detail) bool {
	rest, ok := strings.CutPrefix(id, d.path+"/")
	return ok && rest != "" && len(id) <= 512 && !strings.Contains(rest, "/") && provider.ValidLocator(id) == nil
}

// sshSerial is an SSH certificate's serial as Vault writes it: 16
// hexadecimal digits.
func sshSerial(cert *ssh.Certificate) string { return fmt.Sprintf("%016x", cert.Serial) }
