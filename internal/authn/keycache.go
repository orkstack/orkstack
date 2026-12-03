package authn

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/jwt"
)

// Bounds of an issuer's key-set cache (authn-authz.md §3.1).
const (
	MinKeySetAge       = 5 * time.Minute
	MaxKeySetAge       = time.Hour
	UnknownKidInterval = time.Minute
	// FailureBackoff is how long a failed refresh is not retried while the
	// last good set may still be served, so an outage does not turn every
	// request into a fetch.
	FailureBackoff    = 15 * time.Second
	maxDiscoveryBytes = 1 << 20
	fetchTimeout      = 10 * time.Second
)

// KeyCache is one trusted issuer's key set, held in memory and refreshed
// on its Cache-Control age (bounded MinKeySetAge to MaxKeySetAge) and, for
// an unknown kid, at most once per UnknownKidInterval. When a refresh
// fails the last good set is served for at most the issuer's MaxStale past
// its age; then every kid is unavailable until a refresh succeeds: stale
// for a stated bound, then closed, never open. It implements
// jwt.KeySource.
type KeyCache struct {
	issuer *Issuer
	client *http.Client
	now    func() time.Time

	refresh chan struct{} // one fetch at a time; a waiter leaves when its ctx ends

	mu          sync.Mutex
	set         jwt.KeySet
	have        bool
	freshUntil  time.Time
	lastUnknown time.Time
	lastFailure time.Time
	lastErr     error
	jwksURI     string // from the entry, or from discovery once it succeeded

	// Logger says a jwks_file's failure, its stale bound and its recovery;
	// nil is slog.Default. Set it before the first Key.
	Logger *slog.Logger

	// A jwks_file's state: the digest of the bytes the set was parsed from,
	// when the file was last looked at, when it last read as good, why the
	// last look failed, and the look in flight, if any (one at a time).
	fileDigest  [sha256.Size]byte
	fileChecked time.Time
	fileGood    time.Time
	fileErr     error
	staleSaid   bool
	looking     chan struct{}
	lookBegan   time.Time // on the wall clock, which bounds the read
	hungSaid    bool
	// read reads the file and readTimeout bounds how long a caller waits for
	// it; a test replaces read only to stall it.
	read        func(path string) ([]byte, error)
	readTimeout time.Duration
}

// NewKeyCache returns the cache for one issuer. client nil builds one that
// trusts the issuer's ca_file (or the system roots) and follows no
// redirect. now nil is time.Now. An issuer with jwks_file reads it here and
// never fetches; it reads it again as Key says.
func NewKeyCache(i *Issuer, client *http.Client, now func() time.Time) (*KeyCache, error) {
	if i == nil {
		return nil, errors.New("no issuer")
	}
	if now == nil {
		now = time.Now
	}
	k := &KeyCache{issuer: i, now: now, jwksURI: i.JWKSURI, refresh: make(chan struct{}, 1),
		read: readKeySetFile, readTimeout: fetchTimeout}
	if i.JWKSFile != "" {
		raw, err := k.read(i.JWKSFile)
		if err != nil {
			return nil, fmt.Errorf("issuer %q: jwks_file: %w", i.Name, err)
		}
		set, err := k.parseFileKeySet(raw)
		if err != nil {
			return nil, fmt.Errorf("issuer %q: jwks_file: %w", i.Name, err)
		}
		at := now()
		k.set, k.have = set, true
		k.fileDigest, k.fileChecked, k.fileGood = sha256.Sum256(raw), at, at
		return k, nil
	}
	if client == nil {
		var err error
		if client, err = issuerClient(i.CAFile); err != nil {
			return nil, fmt.Errorf("issuer %q: %w", i.Name, err)
		}
	}
	k.client = client
	return k, nil
}

func issuerClient(caFile string) (*http.Client, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := readBounded(caFile, 1<<20)
		if err != nil {
			return nil, fmt.Errorf("ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("ca_file holds no certificate")
		}
		tlsConfig.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	return &http.Client{
		Transport:     transport,
		Timeout:       fetchTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// readKeySetFile reads a jwks_file, which must be a regular file (a FIFO or a
// device would block or never end), bounded as a key set is.
func readKeySetFile(path string) ([]byte, error) {
	f, err := openNonBlocking(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return readAllBounded(f, path, jwt.MaxKeySetBytes)
}

// parseKeySet reads a key set as the issuer publishes it. An attests: spiffe
// entry's set is read as SPIFFE keeps it, in the trust domain of its
// spiffe_id_prefix: spiffe-helper's JWT bundle file or a SPIFFE bundle, whose
// x509-svid keys never verify a token (§3.4).
func (k *KeyCache) parseKeySet(raw []byte) (jwt.KeySet, error) {
	if k.issuer.Attests != AttestsSPIFFE {
		return jwt.ParseKeySet(raw)
	}
	td, _, err := parseSPIFFEID(k.issuer.SPIFFEIDPrefix, true)
	if err != nil {
		return jwt.KeySet{}, fmt.Errorf("spiffe_id_prefix %q: %w", k.issuer.SPIFFEIDPrefix, err)
	}
	return jwt.ParseSPIFFEKeySet(raw, td)
}

// parseFileKeySet is a jwks_file's set: one with no key that verifies is a
// failure, never a set to serve.
func (k *KeyCache) parseFileKeySet(raw []byte) (jwt.KeySet, error) {
	set, err := k.parseKeySet(raw)
	if err == nil && set.Len() == 0 {
		err = errors.New("the key set holds no key that verifies a token")
	}
	return set, err
}

func readBounded(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readAllBounded(f, path, limit)
}

func readAllBounded(f *os.File, path string, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%s is larger than %d bytes", path, limit)
	}
	return raw, nil
}

// Key implements jwt.KeySource.
func (k *KeyCache) Key(ctx context.Context, kid string) (jwt.PublicKey, bool, error) {
	if k.client == nil {
		return k.fileKey(ctx, kid)
	}
	now := k.now()
	k.mu.Lock()
	fresh := k.have && now.Before(k.freshUntil)
	key, found := k.set.Lookup(kid)
	unknownDue := now.Sub(k.lastUnknown) >= UnknownKidInterval
	k.mu.Unlock()

	switch {
	case fresh && found:
		return key, true, nil
	case fresh && !unknownDue:
		return jwt.PublicKey{}, false, nil
	}

	refreshErr := k.refreshOnce(ctx, fresh)
	now = k.now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.have || !now.Before(k.freshUntil.Add(k.issuer.MaxStale)) {
		return jwt.PublicKey{}, false, jwt.Unavailable(
			fmt.Sprintf("issuer %q's keys could not be refreshed and none are held within their stale bound", k.issuer.Name), refreshErr)
	}
	key, found = k.set.Lookup(kid)
	return key, found, nil
}

// fileKey is Key for an issuer whose keys are a jwks_file. The file is looked
// at again at most once per UnknownKidInterval, one look at a time, and parsed
// again only when its bytes changed: a digest, never its size or modification
// time, which a copy that keeps the time of a same-size rotated set would
// leave alike. The caller that starts a look waits for it at most readTimeout,
// and a look still running then is a failure. While the file fails, the last
// good set is served for the issuer's MaxStale from when the file last read as
// good, and a kid it does not hold is unavailable, not unknown; past that
// every kid is unavailable until the file reads as good again.
func (k *KeyCache) fileKey(ctx context.Context, kid string) (jwt.PublicKey, bool, error) {
	now := k.now()
	k.mu.Lock()
	var done chan struct{}
	switch {
	case k.looking == nil && now.Sub(k.fileChecked) >= UnknownKidInterval:
		done = make(chan struct{})
		k.looking, k.fileChecked, k.lookBegan, k.hungSaid = done, now, time.Now(), false
	case k.looking != nil && !k.hungSaid && time.Since(k.lookBegan) >= k.readTimeout:
		// Whoever asks next records a look that outlasted its bound, so a
		// starter that left early does not leave a hung read served as good.
		k.lookHung()
	}
	k.mu.Unlock()
	if done != nil {
		go k.lookAtFile(now, done)
		timer := time.NewTimer(k.readTimeout)
		select {
		case <-done:
		case <-timer.C:
			k.mu.Lock()
			if k.looking == done && !k.hungSaid {
				k.lookHung()
			}
			k.mu.Unlock()
		case <-ctx.Done():
		}
		timer.Stop()
	}
	now = k.now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.fileErr != nil {
		if !now.Before(k.fileGood.Add(k.issuer.MaxStale)) {
			if !k.staleSaid {
				k.staleSaid = true
				k.logger().Error("a trusted issuer's jwks_file has not read as a key set within its stale bound; its tokens are refused until it does",
					"issuer", k.issuer.Name, "file", k.issuer.JWKSFile, "last_good", k.fileGood, "error", k.fileErr)
			}
			return jwt.PublicKey{}, false, jwt.Unavailable(
				fmt.Sprintf("issuer %q's jwks_file has not read as a key set within its stale bound", k.issuer.Name), k.fileErr)
		}
		key, ok := k.set.Lookup(kid)
		if !ok {
			return jwt.PublicKey{}, false, jwt.Unavailable(
				fmt.Sprintf("issuer %q's jwks_file does not read as a key set, and the last good set holds no such key", k.issuer.Name), k.fileErr)
		}
		return key, true, nil
	}
	key, ok := k.set.Lookup(kid)
	return key, ok, nil
}

func (k *KeyCache) logger() *slog.Logger {
	if k.Logger != nil {
		return k.Logger
	}
	return slog.Default()
}

// lookAtFile reads the jwks_file and keeps its set when its bytes changed and
// parse, or records why it could not; done is its look, closed when it ends.
func (k *KeyCache) lookAtFile(now time.Time, done chan struct{}) {
	defer close(done)
	raw, err := k.read(k.issuer.JWKSFile)
	var set jwt.KeySet
	digest := sha256.Sum256(raw)
	k.mu.Lock()
	same := err == nil && digest == k.fileDigest
	k.mu.Unlock()
	if err == nil && !same {
		set, err = k.parseFileKeySet(raw)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.looking = nil
	if err != nil {
		k.failed(err)
		return
	}
	if k.fileErr != nil {
		k.logger().Info("a trusted issuer's jwks_file reads as a key set again", "issuer", k.issuer.Name, "file", k.issuer.JWKSFile)
	}
	if !same {
		k.set, k.fileDigest = set, digest
	}
	k.fileGood, k.fileErr, k.staleSaid = now, nil, false
}

// lookHung records the look in flight, which outlasted readTimeout, as a
// failure; it stays in flight, so no other starts until it ends. k.mu is held.
func (k *KeyCache) lookHung() {
	k.hungSaid = true
	k.failed(fmt.Errorf("the file did not read within %s", k.readTimeout))
}

// failed records why the jwks_file could not be used, and says it; the set held
// stays. k.mu is held.
func (k *KeyCache) failed(err error) {
	k.fileErr = fmt.Errorf("issuer %q: jwks_file: %w", k.issuer.Name, err)
	k.logger().Warn("a trusted issuer's jwks_file cannot be used; the last good key set is served until the stale bound",
		"issuer", k.issuer.Name, "file", k.issuer.JWKSFile, "served_until", k.fileGood.Add(k.issuer.MaxStale), "error", err)
}

// refreshOnce fetches the key set unless another caller refreshed it while
// this one waited. forUnknown counts the attempt against the unknown-kid
// interval.
//
// The fetch is the cache's own work, not its caller's: it runs detached
// from the caller's cancellation, bounded by fetchTimeout, and holds the
// refresh slot until it ends. A caller whose context ends leaves at once,
// and its departure is never recorded as the issuer's failure, so one
// client that hangs up cannot put every other caller on the backoff.
func (k *KeyCache) refreshOnce(ctx context.Context, forUnknown bool) error {
	select {
	case k.refresh <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	release := true
	defer func() {
		if release {
			<-k.refresh
		}
	}()
	k.mu.Lock()
	now := k.now()
	if !k.lastFailure.IsZero() && now.Sub(k.lastFailure) < FailureBackoff {
		err := k.lastErr
		k.mu.Unlock()
		return err // a refresh failed moments ago: serve what is held, or refuse
	}
	if forUnknown {
		if now.Sub(k.lastUnknown) < UnknownKidInterval {
			k.mu.Unlock()
			return nil // another caller just refreshed for an unknown kid
		}
		k.lastUnknown = now
	} else if k.have && now.Before(k.freshUntil) {
		k.mu.Unlock()
		return nil // refreshed by another caller while this one waited
	}
	jwksURI := k.jwksURI
	k.mu.Unlock()

	result := make(chan error, 1)
	release = false // the fetch owns the slot now
	go func() {
		defer func() { <-k.refresh }()
		result <- k.fetchAndStore(context.WithoutCancel(ctx), jwksURI)
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fetchAndStore fetches the key set and stores the outcome: the set and its
// age, or the failure that starts the backoff.
func (k *KeyCache) fetchAndStore(ctx context.Context, jwksURI string) error {
	set, header, uri, err := k.fetch(ctx, jwksURI)
	now := k.now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if err != nil {
		k.lastFailure, k.lastErr = now, err
		return err
	}
	k.lastFailure, k.lastErr = time.Time{}, nil
	k.set, k.have = set, true
	age := keySetAge(header)
	if k.issuer.Attests != "" {
		age = min(age, MaxAttestingKeySetAge)
	}
	k.freshUntil = now.Add(age)
	if k.issuer.JWKSURI == "" {
		k.jwksURI = uri
	}
	return nil
}

// fetch discovers the key set's URI when it is not yet known, then reads
// and parses the set.
func (k *KeyCache) fetch(ctx context.Context, jwksURI string) (jwt.KeySet, http.Header, string, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	if jwksURI == "" {
		uri, err := k.discover(ctx)
		if err != nil {
			return jwt.KeySet{}, nil, "", err
		}
		jwksURI = uri
	}
	raw, header, err := k.get(ctx, jwksURI, jwt.MaxKeySetBytes)
	if err != nil {
		return jwt.KeySet{}, nil, "", err
	}
	set, err := k.parseKeySet(raw)
	if err == nil && set.Len() == 0 {
		err = errors.New("the key set holds no key that verifies a token")
	}
	if err != nil {
		return jwt.KeySet{}, nil, "", fmt.Errorf("key set: %w", err)
	}
	return set, header, jwksURI, nil
}

// discover reads the issuer's discovery document (authn-authz.md §2,
// rule 6): it must state the configured issuer exactly, and its jwks_uri
// must be https on the issuer's own host.
func (k *KeyCache) discover(ctx context.Context) (string, error) {
	base := strings.TrimSuffix(k.issuer.Issuer, "/")
	raw, _, err := k.get(ctx, base+"/.well-known/openid-configuration", maxDiscoveryBytes)
	if err != nil {
		return "", fmt.Errorf("discovery: %w", err)
	}
	return checkDiscovery(raw, k.issuer.Issuer)
}

// checkDiscovery reads an issuer's discovery document: it must state the
// configured issuer exactly, and its jwks_uri must be https on the issuer's
// own host, with no user information.
func checkDiscovery(raw []byte, configured string) (string, error) {
	var doc struct {
		Issuer  string `json:"issuer"`
		JWKSURI string `json:"jwks_uri"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("discovery document: %w", err)
	}
	if doc.Issuer != configured {
		return "", fmt.Errorf("discovery document states issuer %q, not the configured %q", doc.Issuer, configured)
	}
	jwks, err := url.Parse(doc.JWKSURI)
	issuer, issErr := url.Parse(configured)
	if err != nil || issErr != nil || jwks.Scheme != "https" || !strings.EqualFold(jwks.Host, issuer.Host) || jwks.User != nil {
		return "", fmt.Errorf("discovery's jwks_uri %q is not https on the issuer's own host; pin jwks_uri or supply jwks_file", doc.JWKSURI)
	}
	return doc.JWKSURI, nil
}

func (k *KeyCache) get(ctx context.Context, rawURL string, limit int64) ([]byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, nil, err
	}
	// A key set's own media type first (RFC 7517 §8.5): a Kubernetes API
	// server's /openid/v1/jwks produces it alone, and refuses (406) a request
	// that accepts only application/json.
	req.Header.Set("Accept", "application/jwk-set+json, application/json")
	resp, err := k.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("GET %s: %s", rawURL, resp.Status)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, nil, fmt.Errorf("GET %s: %w", rawURL, err)
	}
	if int64(len(raw)) > limit {
		return nil, nil, fmt.Errorf("GET %s: more than %d bytes", rawURL, limit)
	}
	return raw, resp.Header, nil
}

// keySetAge is the Cache-Control max-age, bounded to MinKeySetAge and
// MaxKeySetAge; MinKeySetAge when none is given.
func keySetAge(h http.Header) time.Duration {
	age := MinKeySetAge
	for _, directive := range strings.Split(h.Get("Cache-Control"), ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(directive), "=")
		if strings.EqualFold(name, "max-age") {
			if n, err := strconv.ParseInt(strings.Trim(value, `"`), 10, 64); err == nil && n >= 0 {
				age = time.Duration(min(n, int64(MaxKeySetAge/time.Second))) * time.Second
			}
		}
	}
	return max(MinKeySetAge, min(age, MaxKeySetAge))
}
