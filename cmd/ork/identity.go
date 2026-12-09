package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// maxKeyFileBytes bounds one signing key file: a PEM RSA key of 8192 bits
// is under 7 KiB.
const maxKeyFileBytes = 64 << 10

// identityConfig is the identity.* settings (docs/TASK_IDENTITY.md).
type identityConfig struct {
	issuer          string
	serveDiscovery  bool
	keyFiles        []string
	algorithm       jwt.Algorithm
	activationDelay time.Duration
	verifyPublished bool
	subjectFormat   identity.Format
	trustDomain     string
	// copyFile and copyMaxAge are identity.keys_copy_file and
	// identity.keys_copy_max_age: the published keys kept on disk, and how
	// old a copy may be and still decide.
	copyFile   string
	copyMaxAge time.Duration
	// attemptsExtra, attemptsMaxExtra and attemptsMax are
	// identity.attempts.*, the cap on attempts that hold an identity.
	attemptsExtra, attemptsMaxExtra, attemptsMax int
	// admissionCacheBytes is identity.admission_cache_bytes, the bound on
	// the admission records a replica's mints keep.
	admissionCacheBytes int
	// tokenTTL is identity.token.ttl, min_ttl and max_ttl.
	tokenTTL identity.TTLBounds
	// instanceMaxTTL is identity.token.instance_max_ttl: an event source's
	// instance's token lives no longer.
	instanceMaxTTL time.Duration
	// issuanceRecords is identity.issuance.records; unscopedOrkers is
	// identity.unscoped_orkers.
	issuanceRecords, unscopedOrkers string
	// commitWait is identity.results.commit_wait.
	commitWait time.Duration
}

// The bounds of identity.keys_copy_max_age.
const (
	minKeysCopyMaxAge = 5 * time.Minute
	maxKeysCopyMaxAge = 24 * time.Hour
)

// enabled says task identity is on: identity.issuer is set.
func (c identityConfig) enabled() bool { return c.issuer != "" }

// hasKeys says the engine holds signing keys: with no issuer they sign no
// token and nothing is served, and still sign what engines hand each other.
func (c identityConfig) hasKeys() bool { return len(c.keyFiles) > 0 }

// identityFromEnv reads the identity.* settings. Every error refuses the
// boot, naming its setting.
func identityFromEnv(lookup func(string) (string, bool)) (identityConfig, error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}
	c := identityConfig{
		serveDiscovery:      identity.DefaultServeDiscovery,
		algorithm:           identity.DefaultAlgorithm,
		activationDelay:     identity.DefaultActivationDelay,
		verifyPublished:     identity.DefaultVerifyPublished,
		subjectFormat:       identity.DefaultSubjectFormat,
		trustDomain:         get("ORK_IDENTITY_SPIFFE_TRUST_DOMAIN"),
		copyFile:            get("ORK_IDENTITY_KEYS_COPY_FILE"),
		copyMaxAge:          identity.DefaultKeysCopyMaxAge,
		attemptsExtra:       identity.DefaultAttemptsExtra,
		attemptsMaxExtra:    identity.DefaultAttemptsMaxExtra,
		attemptsMax:         identity.DefaultAttemptsMax,
		admissionCacheBytes: identity.DefaultAdmissionCacheBytes,
		tokenTTL:            identity.TTLBounds{Default: identity.DefaultTokenTTL, Min: identity.DefaultTokenMinTTL, Max: identity.DefaultTokenMaxTTL},
		instanceMaxTTL:      identity.DefaultInstanceMaxTTL,
		issuanceRecords:     identity.IssuanceRequired,
		commitWait:          identity.DefaultCommitWait,
		unscopedOrkers:      identity.UnscopedRefuse,
	}
	var err error
	if raw := get("ORK_IDENTITY_ISSUER"); raw != "" {
		if c.issuer, err = identity.CheckIssuerURL(raw); err != nil {
			return c, fmt.Errorf("identity.issuer (ORK_IDENTITY_ISSUER): %w", err)
		}
	}
	for _, b := range []struct {
		env, setting string
		into         *bool
	}{
		{"ORK_IDENTITY_SERVE_DISCOVERY", "identity.serve_discovery", &c.serveDiscovery},
		{"ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED", "identity.signing.verify_published", &c.verifyPublished},
	} {
		if raw := get(b.env); raw != "" {
			if *b.into, err = strconv.ParseBool(raw); err != nil {
				return c, fmt.Errorf("%s (%s) %q is not true or false", b.setting, b.env, raw)
			}
		}
	}
	for _, f := range strings.Split(get("ORK_IDENTITY_SIGNING_KEY_FILES"), ",") {
		if f = strings.TrimSpace(f); f != "" {
			c.keyFiles = append(c.keyFiles, f)
		}
	}
	if raw := get("ORK_IDENTITY_SIGNING_ALGORITHM"); raw != "" {
		if c.algorithm, err = jwt.ParseAlgorithm(raw); err != nil {
			return c, fmt.Errorf("identity.signing.algorithm (ORK_IDENTITY_SIGNING_ALGORITHM): %w", err)
		}
	}
	if raw := get("ORK_IDENTITY_SIGNING_ACTIVATION_DELAY"); raw != "" {
		if c.activationDelay, err = time.ParseDuration(raw); err != nil || c.activationDelay < 0 {
			return c, fmt.Errorf("identity.signing.activation_delay (ORK_IDENTITY_SIGNING_ACTIVATION_DELAY) %q is not a duration of zero or more", raw)
		}
	}
	if c.copyFile != "" && !filepath.IsAbs(c.copyFile) {
		return c, fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE) %q is not an absolute path", c.copyFile)
	}
	if raw := get("ORK_IDENTITY_KEYS_COPY_MAX_AGE"); raw != "" {
		if c.copyMaxAge, err = time.ParseDuration(raw); err != nil || c.copyMaxAge < minKeysCopyMaxAge || c.copyMaxAge > maxKeysCopyMaxAge {
			return c, fmt.Errorf("identity.keys_copy_max_age (ORK_IDENTITY_KEYS_COPY_MAX_AGE) %q is not a duration from %s to %s", raw, minKeysCopyMaxAge, maxKeysCopyMaxAge)
		}
	}
	if err := c.readAttemptsAndTokens(get); err != nil {
		return c, err
	}
	if c.subjectFormat, err = identity.ParseFormat(get("ORK_IDENTITY_SUBJECT_FORMAT")); err != nil {
		return c, fmt.Errorf("identity.subject_format (ORK_IDENTITY_SUBJECT_FORMAT): %w", err)
	}
	if c.trustDomain != "" {
		if err := identity.ValidTrustDomain(c.trustDomain); err != nil {
			return c, fmt.Errorf("identity.spiffe.trust_domain (ORK_IDENTITY_SPIFFE_TRUST_DOMAIN): %w", err)
		}
	}
	if !c.enabled() {
		return c, nil
	}
	if c.subjectFormat == identity.FormatSPIFFE && c.trustDomain == "" {
		return c, errors.New("identity.subject_format (ORK_IDENTITY_SUBJECT_FORMAT) is spiffe, and identity.spiffe.trust_domain (ORK_IDENTITY_SPIFFE_TRUST_DOMAIN) is not set")
	}
	if len(c.keyFiles) == 0 {
		return c, errors.New("identity.issuer (ORK_IDENTITY_ISSUER) is set, and identity.signing.key_files (ORK_IDENTITY_SIGNING_KEY_FILES) lists no key")
	}
	return c, nil
}

// checkBoot refuses an issuer the deployment's store cannot carry: on the
// local backend no other engine reads the keys a replica published. It
// refuses an engine whose auth.mode is observe or enforce with no signing
// key, issuer or not: in those modes a record can say "verified", and one
// that nothing can check afterwards is worth less than "asserted".
func (c identityConfig) checkBoot(backend, mode string) error {
	if c.enabled() && backend == artifacts.BackendLocal {
		return errors.New("identity.issuer (ORK_IDENTITY_ISSUER) needs shared object storage: on the local backend no other engine reads the keys one publishes")
	}
	if !c.hasKeys() && (mode == authn.ModeObserve || mode == authn.ModeEnforce) {
		return fmt.Errorf("auth.mode (ORK_AUTH_MODE) is %s, and identity.signing.key_files (ORK_IDENTITY_SIGNING_KEY_FILES) lists no key: in observe and enforce an engine signs what it hands other engines, also with identity.issuer unset (docs/TASK_IDENTITY.md)", mode)
	}
	return nil
}

// checkCopyFile proves the engine can keep its copy of the published keys:
// it writes and removes a file beside it, and refuses a copy already there
// that is not a regular file only its owner can write, which the engine
// would never load.
func (c identityConfig) checkCopyFile() error {
	if c.copyFile == "" {
		return nil
	}
	if info, err := os.Lstat(c.copyFile); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0o022 != 0 {
			return fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE) %s is not a regular file only its owner can write (%s); remove it, and the engine writes it 0600", c.copyFile, info.Mode())
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE): %w", err)
	}
	probe, err := os.CreateTemp(filepath.Dir(c.copyFile), ".ork-keys-copy-probe-*")
	if err != nil {
		return fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE): the engine cannot write beside %s: %w", c.copyFile, err)
	}
	name := probe.Name()
	cerr := probe.Close()
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE): remove the probe %s: %w", name, err)
	}
	if cerr != nil {
		return fmt.Errorf("identity.keys_copy_file (ORK_IDENTITY_KEYS_COPY_FILE): the engine cannot write beside %s: %w", c.copyFile, cerr)
	}
	return nil
}

// loadKeys reads identity.signing.key_files in order.
func (c identityConfig) loadKeys() ([]*jwt.Signer, error) {
	keys := make([]*jwt.Signer, 0, len(c.keyFiles))
	for _, path := range c.keyFiles {
		raw, err := readKeyFile(path)
		if err != nil {
			return nil, fmt.Errorf("identity.signing.key_files: %s: %w", path, err)
		}
		k, err := jwt.ParsePrivateKeyPEM(raw)
		if err != nil {
			return nil, fmt.Errorf("identity.signing.key_files: %s: %w", path, err)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// readKeyFile reads one key file: a regular file, which a FIFO or a device
// is not, so a mistyped path cannot hang the boot.
func readKeyFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file (%s)", info.Mode().Type())
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxKeyFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxKeyFileBytes {
		return nil, fmt.Errorf("more than %d bytes; a key file holds one PEM key", maxKeyFileBytes)
	}
	return raw, nil
}

// newIssuer loads the keys and builds the issuer; it reads nothing yet.
func (c identityConfig) newIssuer(store identity.KeyStore, engineName string, clockSkew time.Duration, observer identity.CopyObserver, logger *slog.Logger) (*identity.Issuer, error) {
	keys, err := c.loadKeys()
	if err != nil {
		return nil, err
	}
	for _, path := range c.keyFiles {
		if info, err := os.Stat(path); err == nil && info.Mode().Perm()&0o077 != 0 && logger != nil {
			logger.Warn("identity: a signing key file can be read by users other than its owner; make it 0600", "setting", "identity.signing.key_files", "path", path, "mode", info.Mode().Perm().String())
		}
	}
	return identity.New(identity.Config{
		URL: c.issuer, Keys: keys, Algorithm: c.algorithm, ActivationDelay: c.activationDelay,
		VerifyPublished: c.verifyPublished, SubjectFormat: c.subjectFormat, TrustDomain: c.trustDomain,
		Engine: engineName, ClockSkew: clockSkew, CopyFile: c.copyFile, CopyMaxAge: c.copyMaxAge, Observer: observer,
	}, store, identity.NewHTTPLiveIssuer(c.issuer), logger)
}

// setupIssuer builds the issuer, publishes this replica's keys, and keeps
// the document read each minute until ctx ends. A store that does not
// answer at boot is not fatal: the issuer signs nothing until it has read
// the document, or loaded its copy on disk, and its loop publishes once the
// store answers. Nil when the engine holds no signing key; with keys and no
// issuer it signs no token and serves nothing.
func setupIssuer(ctx context.Context, c identityConfig, storeCfg artifacts.Config, engineName string, clockSkew time.Duration, observer identity.CopyObserver, logger *slog.Logger) (*identity.Issuer, error) {
	if !c.hasKeys() {
		return nil, nil
	}
	store, err := artifacts.NewPublishedKeysStore(ctx, storeCfg)
	if err != nil {
		return nil, fmt.Errorf("open the published signing keys: %w", err)
	}
	issuer, err := c.newIssuer(store, engineName, clockSkew, observer, logger)
	if err != nil {
		return nil, err
	}
	if err := issuer.Publish(ctx); err != nil {
		// A document this release cannot read, or a change its rules
		// refuse, never clears by waiting: the engine does not start as if
		// it could sign. A store that does not answer is retried.
		if errors.Is(err, artifacts.ErrPublishedKeysUnreadable) || errors.Is(err, artifacts.ErrPublishedKeysRefused) {
			return nil, fmt.Errorf("identity: %w", err)
		}
		logger.Error("identity: the signing keys could not be published at boot; retrying each minute", "err", err)
	}
	go issuer.Run(ctx)
	logger.Info("identity signing keys", "issuer", c.issuer, "keys", len(c.keyFiles), "algorithm", c.algorithm,
		"subject_format", c.subjectFormat, "trust_domain", c.trustDomain, "serve_discovery", c.serveDiscovery,
		"keys_copy_file", c.copyFile, "keys_copy_max_age", c.copyMaxAge)
	return issuer, nil
}

// readAttemptsAndTokens reads identity.attempts.*, identity.token.*,
// identity.issuance.records and identity.unscoped_orkers. Each value
// outside its bounds refuses the boot, naming its setting.
func (c *identityConfig) readAttemptsAndTokens(get func(string) string) error {
	for _, n := range []struct {
		env, setting string
		into         *int
		lo, hi       int
	}{
		{"ORK_IDENTITY_ATTEMPTS_MAX_EXTRA", "identity.attempts.max_extra", &c.attemptsMaxExtra, 0, artifacts.MaxAttemptsExtra},
		{"ORK_IDENTITY_ATTEMPTS_MAX", "identity.attempts.max", &c.attemptsMax, 1, artifacts.MaxAttemptSlots},
		{"ORK_IDENTITY_ATTEMPTS_EXTRA", "identity.attempts.extra", &c.attemptsExtra, 0, -1},
		{"ORK_IDENTITY_ADMISSION_CACHE_BYTES", "identity.admission_cache_bytes", &c.admissionCacheBytes, identity.MinAdmissionCacheBytes, identity.MaxAdmissionCacheBytes},
	} {
		hi := n.hi
		if hi < 0 {
			hi = c.attemptsMaxExtra // extra is bounded by max_extra, read first
		}
		if raw := get(n.env); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v < n.lo || v > hi {
				return fmt.Errorf("%s (%s) %q is not a whole number from %d to %d", n.setting, n.env, raw, n.lo, hi)
			}
			*n.into = v
		}
	}
	if c.attemptsExtra > c.attemptsMaxExtra {
		return fmt.Errorf("identity.attempts.extra (%d) is above identity.attempts.max_extra (%d)", c.attemptsExtra, c.attemptsMaxExtra)
	}
	for _, d := range []struct {
		env, setting string
		into         *time.Duration
	}{
		{"ORK_IDENTITY_TOKEN_TTL", "identity.token.ttl", &c.tokenTTL.Default},
		{"ORK_IDENTITY_TOKEN_MIN_TTL", "identity.token.min_ttl", &c.tokenTTL.Min},
		{"ORK_IDENTITY_TOKEN_MAX_TTL", "identity.token.max_ttl", &c.tokenTTL.Max},
		{"ORK_IDENTITY_TOKEN_INSTANCE_MAX_TTL", "identity.token.instance_max_ttl", &c.instanceMaxTTL},
	} {
		if raw := get(d.env); raw != "" {
			v, err := time.ParseDuration(raw)
			if err != nil || v <= 0 {
				return fmt.Errorf("%s (%s) %q is not a duration above zero", d.setting, d.env, raw)
			}
			*d.into = v
		}
	}
	if raw := get("ORK_IDENTITY_RESULTS_COMMIT_WAIT"); raw != "" {
		v, err := time.ParseDuration(raw)
		if err != nil || v < identity.MinCommitWait || v > identity.MaxCommitWait {
			return fmt.Errorf("identity.results.commit_wait (ORK_IDENTITY_RESULTS_COMMIT_WAIT) %q is not a duration from %s to %s", raw, identity.MinCommitWait, identity.MaxCommitWait)
		}
		c.commitWait = v
	}
	switch t := c.tokenTTL; {
	case t.Max > identity.MaxTokenTTL:
		return fmt.Errorf("identity.token.max_ttl (ORK_IDENTITY_TOKEN_MAX_TTL) %s is more than %s", t.Max, identity.MaxTokenTTL)
	case t.Max < t.Min:
		return fmt.Errorf("identity.token.max_ttl (ORK_IDENTITY_TOKEN_MAX_TTL) %s is below identity.token.min_ttl (%s)", t.Max, t.Min)
	case t.Default < t.Min || t.Default > t.Max:
		return fmt.Errorf("identity.token.ttl (ORK_IDENTITY_TOKEN_TTL) %s is not from identity.token.min_ttl (%s) to identity.token.max_ttl (%s)", t.Default, t.Min, t.Max)
	case c.instanceMaxTTL < t.Min:
		return fmt.Errorf("identity.token.instance_max_ttl (ORK_IDENTITY_TOKEN_INSTANCE_MAX_TTL) %s is below identity.token.min_ttl (%s)", c.instanceMaxTTL, t.Min)
	}
	for _, e := range []struct {
		env, setting string
		into         *string
		allowed      []string
	}{
		{"ORK_IDENTITY_ISSUANCE_RECORDS", "identity.issuance.records", &c.issuanceRecords, []string{identity.IssuanceRequired, identity.IssuanceOff}},
		{"ORK_IDENTITY_UNSCOPED_ORKERS", "identity.unscoped_orkers", &c.unscopedOrkers, []string{identity.UnscopedRefuse, identity.UnscopedReport}},
	} {
		if raw := get(e.env); raw != "" {
			if raw != e.allowed[0] && raw != e.allowed[1] {
				return fmt.Errorf("%s (%s) %q is not %s or %s", e.setting, e.env, raw, e.allowed[0], e.allowed[1])
			}
			*e.into = raw
		}
	}
	return nil
}

// checkInstanceTokenBounds finds settings under which event sources could
// end their instances on a spurious revoke: a hold lasts one readmit interval
// plus the hold-down check's worst case, and a token refreshed from a third
// of its life has two thirds of min_ttl left when a hold can first refuse
// it (docs/TASK_IDENTITY.md, "An event source's instance").
func checkInstanceTokenBounds(c identityConfig, readmit time.Duration) error {
	if hold, room := readmit+identity.HoldDownWorstCase, c.tokenTTL.Min*2/3; hold > room {
		return fmt.Errorf("event_sources.readmit (%s) plus the hold-down check's worst case (%s) is %s, above two thirds of identity.token.min_ttl (%s): lower the readmit or raise min_ttl",
			readmit, identity.HoldDownWorstCase, hold, room)
	}
	return nil
}

// sourceIdentityUnavailable says why a source that declares identities
// cannot run on this deployment, or "": the instance-token bound when event
// sources are on and an issuer is configured. It never stops the boot, so an
// upgraded deployment boots with event sources on by default: the list
// reports it, the save or restart of a source that declares identities is
// refused with it (EVENT_SOURCES_IDENTITY_UNAVAILABLE), and an instance's
// mint is refused IDENTITY_ENGINE_REFUSED naming it; every source that
// declares none runs.
func sourceIdentityUnavailable(c identityConfig, s eventsources.Settings) string {
	if !s.Enabled || !c.enabled() {
		return ""
	}
	if err := checkInstanceTokenBounds(c, s.Readmit); err != nil {
		return err.Error()
	}
	return ""
}
