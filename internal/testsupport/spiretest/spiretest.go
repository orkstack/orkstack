// Package spiretest runs SPIRE for tests: the server, an agent attested by a
// join token, and spiffe-helper as the workload, which writes a JWT-SVID for
// one audience and the trust domain's JWT bundle to files and keeps them
// fresh, as an Orker's token_file reads them. The images are the ones
// deploy/spire-server-image.txt, deploy/spire-agent-image.txt and
// deploy/spiffe-helper-image.txt pin; a host that lacks one pulls it once,
// here, by its digest. The three share the server's network namespace, and
// the helper the agent's process namespace, so the agent's `unix` workload
// attestor reads the helper's uid. The server signs JWT-SVIDs with `iss` set
// (`jwt_issuer`), and its JWT authority is rotated on demand
// (RotateJWTAuthority, TaintAndRevokeJWTAuthority).
//
// Nothing here fails on demand: a key set that cannot be reached is
// internal/testsupport/faultproxy's. No SPIRE library is linked: the tests
// read the files, as an Orker does.
package spiretest

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The files that pin the images.
const (
	ServerImageFile = "deploy/spire-server-image.txt"
	AgentImageFile  = "deploy/spire-agent-image.txt"
	HelperImageFile = "deploy/spiffe-helper-image.txt"
)

// The defaults of Options.
const (
	DefaultTrustDomain = "orkstack.test"
	DefaultIssuer      = "https://spire.orkstack.test"
	DefaultAudience    = "orkstack-test"
)

// The files the helper writes, under Options.Dir's out/.
const (
	SVIDFile   = "svid.jwt"
	BundleFile = "bundle.json"
)

type pin struct {
	file  string
	shape *regexp.Regexp
	want  string
}

var (
	serverPin = pin{ServerImageFile, regexp.MustCompile(`^ghcr\.io/spiffe/spire-server:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`),
		"ghcr.io/spiffe/spire-server:X.Y.Z@sha256:<64 hex>"}
	agentPin = pin{AgentImageFile, regexp.MustCompile(`^ghcr\.io/spiffe/spire-agent:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`),
		"ghcr.io/spiffe/spire-agent:X.Y.Z@sha256:<64 hex>"}
	helperPin = pin{HelperImageFile, regexp.MustCompile(`^ghcr\.io/spiffe/spiffe-helper:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`),
		"ghcr.io/spiffe/spiffe-helper:X.Y.Z@sha256:<64 hex>"}
)

// ErrNoImage is an image the daemon does not hold and could not pull, or no
// docker at all: a missing prerequisite.
var ErrNoImage = errors.New("a SPIRE image is not on this host")

func (p pin) image(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p.file)))
	if err != nil {
		return "", fmt.Errorf("spiretest: read %s: %w", p.file, err)
	}
	return p.from(string(data))
}

func (p pin) from(data string) (string, error) {
	for _, line := range strings.Split(data, "\n") {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !p.shape.MatchString(line) {
			return "", fmt.Errorf("spiretest: %s names %q, not %s", p.file, line, p.want)
		}
		return line, nil
	}
	return "", fmt.Errorf("spiretest: %s names no image", p.file)
}

// Options is one SPIRE to start.
type Options struct {
	// Root is the repository root.
	Root string
	// TrustDomain, Issuer and Audience: the defaults when empty.
	TrustDomain, Issuer, Audience string
	// WorkloadPath is the path of the SPIFFE ID the helper is issued, under
	// the trust domain: "/orkers/orker-0" when empty.
	WorkloadPath string
	// SVIDTTL is the JWT-SVID's life; the server's default (5 m) when zero.
	SVIDTTL time.Duration
	// ProofID and Owner label the containers as a proof's own.
	ProofID, Owner string
}

// SPIRE is one server, agent and helper that run.
type SPIRE struct {
	// TrustDomain, Issuer and Audience are the SVIDs'; SPIFFEID the helper's.
	TrustDomain, Issuer, Audience, SPIFFEID string
	// SVIDPath and BundlePath are the files the helper keeps fresh.
	SVIDPath, BundlePath string
	// ServerID, AgentID and HelperID are the containers.
	ServerID, AgentID, HelperID string
	// Ready is how long it took until the helper's first SVID and bundle were
	// written.
	Ready time.Duration
}

// Start starts the three, waits at most a minute for the helper's first SVID
// and bundle, and stops them when t ends. Their configuration and the helper's
// files are in t.TempDir().
func Start(ctx context.Context, t testing.TB, o Options) (*SPIRE, error) {
	t.Helper()
	var s *SPIRE
	t.Cleanup(func() {
		if s == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.Stop(ctx); err != nil {
			t.Errorf("%v", err)
		}
	})
	// The cleanup reads only what started set: Launch returns nil when it
	// fails, and what did start is stopped all the same.
	got, err := Launch(ctx, o, t.TempDir(), func(started *SPIRE) { s = started })
	return got, err
}

// Launch starts the three with their configuration and the helper's files
// under dir, and waits at most a minute for the helper's first SVID and
// bundle. started is called once the SPIRE exists, before its first
// container, so a caller can stop what did start when Launch fails. Nothing
// stops them but Stop: the development stack (test/tools/spirerun) keeps
// them as long as it runs.
func Launch(ctx context.Context, o Options, dir string, started func(*SPIRE)) (*SPIRE, error) {
	if o.SVIDTTL != 0 && o.SVIDTTL < time.Second {
		return nil, fmt.Errorf("spiretest: an SVID TTL of %s is under SPIRE's one-second grain", o.SVIDTTL)
	}
	images := map[string]string{}
	for _, named := range []struct {
		name string
		pin  pin
	}{{"server", serverPin}, {"agent", agentPin}, {"helper", helperPin}} {
		image, err := named.pin.image(o.Root)
		if err != nil {
			return nil, err
		}
		images[named.name] = image
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNoImage, err)
	}
	for _, name := range []string{"server", "agent", "helper"} {
		if err := ensureImage(ctx, images[name]); err != nil {
			return nil, err
		}
	}
	o = o.withDefaults()
	s := &SPIRE{TrustDomain: o.TrustDomain, Issuer: o.Issuer, Audience: o.Audience,
		SPIFFEID: "spiffe://" + o.TrustDomain + o.WorkloadPath}
	conf, sockets, out := filepath.Join(dir, "conf"), filepath.Join(dir, "sockets"), filepath.Join(dir, "out")
	for _, d := range []string{dir, conf, sockets, out} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("spiretest: %w", err)
		}
		if err := os.Chmod(d, 0o777); err != nil {
			return nil, fmt.Errorf("spiretest: %w", err)
		}
	}
	s.SVIDPath, s.BundlePath = filepath.Join(out, SVIDFile), filepath.Join(out, BundleFile)
	// A dir used before holds the last SPIRE's files, which the first wait
	// below would take for this one's, and its agent's socket.
	for _, f := range []string{s.SVIDPath, s.BundlePath, filepath.Join(sockets, "agent.sock")} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("spiretest: %w", err)
		}
	}
	files := map[string]string{"server.conf": serverConf(o), "agent.conf": agentConf(o), "helper.conf": helperConf(o)}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(conf, name), []byte(body), 0o644); err != nil {
			return nil, fmt.Errorf("spiretest: %w", err)
		}
	}
	labels := []string{"--label", "orkstack.spiretest=" + o.TrustDomain}
	if o.Owner != "" {
		labels = append(labels, "--label", "orkstack.proof="+o.ProofID, "--label", "orkstack.proof.owner="+o.Owner)
	}
	if started != nil {
		started(s)
	}
	began := time.Now()
	id, err := run(ctx, append(append([]string{"--tmpfs", "/tmp:rw,mode=1777", "-v", conf + ":/conf:ro"}, labels...),
		images["server"], "-config", "/conf/server.conf"))
	if err != nil {
		return nil, err
	}
	s.ServerID = id
	if err := s.serverReady(ctx); err != nil {
		return nil, s.failed(err, s.ServerID)
	}
	raw, err := s.server(ctx, "token", "generate", "-spiffeID", "spiffe://"+o.TrustDomain+"/agent")
	if err != nil {
		return nil, s.failed(err, s.ServerID)
	}
	token, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "Token: ")
	if !ok {
		return nil, s.failed(fmt.Errorf("spiretest: token generate answered %q", raw), s.ServerID)
	}
	entry := []string{"entry", "create", "-parentID", "spiffe://" + o.TrustDomain + "/agent",
		"-spiffeID", s.SPIFFEID, "-selector", "unix:uid:" + strconv.Itoa(os.Getuid())}
	if o.SVIDTTL > 0 {
		entry = append(entry, "-jwtSVIDTTL", strconv.Itoa(int((o.SVIDTTL+time.Second-1)/time.Second)))
	}
	if _, err := s.server(ctx, entry...); err != nil {
		return nil, s.failed(err, s.ServerID)
	}
	if id, err = run(ctx, append(append([]string{"--network", "container:" + s.ServerID, "--tmpfs", "/tmp:rw,mode=1777",
		"-v", conf + ":/conf:ro", "-v", sockets + ":/sockets"}, labels...),
		images["agent"], "-config", "/conf/agent.conf", "-joinToken", token)); err != nil {
		return nil, err
	}
	s.AgentID = id
	if id, err = run(ctx, append(append([]string{"--network", "container:" + s.ServerID, "--pid", "container:" + s.AgentID,
		"--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"-v", conf + ":/conf:ro", "-v", sockets + ":/sockets", "-v", out + ":/out"}, labels...),
		images["helper"], "-config", "/conf/helper.conf")); err != nil {
		return nil, err
	}
	s.HelperID = id
	if err := s.waitFor(ctx); err != nil {
		return nil, s.failed(err, s.ServerID, s.AgentID, s.HelperID)
	}
	s.Ready = time.Since(began)
	return s, nil
}

func (o Options) withDefaults() Options {
	if o.TrustDomain == "" {
		o.TrustDomain = DefaultTrustDomain
	}
	if o.Issuer == "" {
		o.Issuer = DefaultIssuer
	}
	if o.Audience == "" {
		o.Audience = DefaultAudience
	}
	if o.WorkloadPath == "" {
		o.WorkloadPath = "/orkers/orker-0"
	}
	return o
}

func serverConf(o Options) string {
	ttl := ""
	if o.SVIDTTL > 0 {
		ttl = fmt.Sprintf("\n    default_jwt_svid_ttl = %q", o.SVIDTTL.String())
	}
	return fmt.Sprintf(`server {
    bind_address = "127.0.0.1"
    bind_port = "8081"
    trust_domain = %q
    data_dir = "/tmp/data"
    log_level = "WARN"
    jwt_issuer = %q%s
}

plugins {
    DataStore "sql" {
        plugin_data {
            database_type = "sqlite3"
            connection_string = "/tmp/data/datastore.sqlite3"
        }
    }
    KeyManager "memory" {
        plugin_data {}
    }
    NodeAttestor "join_token" {
        plugin_data {}
    }
}
`, o.TrustDomain, o.Issuer, ttl)
}

func agentConf(o Options) string {
	return fmt.Sprintf(`agent {
    data_dir = "/tmp/agent"
    log_level = "WARN"
    server_address = "127.0.0.1"
    server_port = "8081"
    socket_path = "/sockets/agent.sock"
    trust_domain = %q
    insecure_bootstrap = true
}

plugins {
    NodeAttestor "join_token" {
        plugin_data {}
    }
    KeyManager "memory" {
        plugin_data {}
    }
    WorkloadAttestor "unix" {
        plugin_data {}
    }
}
`, o.TrustDomain)
}

func helperConf(o Options) string {
	return fmt.Sprintf(`agent_address = "/sockets/agent.sock"
cert_dir = "/out"
daemon_mode = true
jwt_bundle_file_name = %q
jwt_svids = [{jwt_audience = %q, jwt_svid_file_name = %q}]
`, BundleFile, o.Audience, SVIDFile)
}

func run(ctx context.Context, args []string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", append([]string{"run", "-d", "--rm", "--pull", "never"}, args...)...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("spiretest: docker run: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// server runs a spire-server command in the server's container.
func (s *SPIRE) server(ctx context.Context, args ...string) ([]byte, error) {
	out, err := exec.CommandContext(ctx, "docker", append([]string{"exec", s.ServerID, "/opt/spire/bin/spire-server"}, args...)...).CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("spiretest: spire-server %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

func (s *SPIRE) serverReady(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last error
	for {
		if _, last = s.server(ctx, "healthcheck"); last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("spiretest: the server is not ready: %w", last)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// waitFor waits until the helper has written an SVID that is a JWT and a
// bundle that reads as a key set; a file caught mid-write is not yet one.
func (s *SPIRE) waitFor(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last error
	for {
		last = nil
		if svid, err := s.SVID(); err != nil {
			last = err
		} else if strings.Count(svid, ".") != 2 {
			last = fmt.Errorf("spiretest: %s is not a JWT yet", s.SVIDPath)
		} else if _, err := s.Bundle(); err != nil {
			last = err
		}
		if last == nil {
			return nil
		}
		for _, id := range []string{s.ServerID, s.AgentID, s.HelperID} {
			if !running(ctx, id) {
				return fmt.Errorf("spiretest: container %s ended before the first SVID was written: %w", id, last)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("spiretest: no SVID and bundle within a minute: %w", last)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func running(ctx context.Context, id string) bool {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", id).Output()
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

// ensureImage pulls image when the daemon lacks it. Only an image that cannot
// be had is ErrNoImage; a daemon that does not answer, or a context that
// ended, is a plain failure.
func ensureImage(ctx context.Context, image string) error {
	if exec.CommandContext(ctx, "docker", "image", "inspect", image).Run() == nil {
		return nil
	}
	out, err := exec.CommandContext(ctx, "docker", "pull", "--quiet", image).CombinedOutput()
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("spiretest: pull %s: %w", image, ctx.Err())
	case strings.Contains(string(out), "Cannot connect to the Docker daemon"):
		return fmt.Errorf("spiretest: pull %s: %v: %s", image, err, strings.TrimSpace(string(out)))
	}
	return fmt.Errorf("%w: pull %s: %v: %s", ErrNoImage, image, err, strings.TrimSpace(string(out)))
}

func (s *SPIRE) failed(err error, ids ...string) error {
	cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var logs bytes.Buffer
	for _, id := range ids {
		out, _ := exec.CommandContext(cleanup, "docker", "logs", "--tail", "30", id).CombinedOutput()
		fmt.Fprintf(&logs, "--- %s\n%s", id, out)
	}
	return fmt.Errorf("%w; logs:\n%s", err, logs.String())
}

// Stop stops the three; --rm removes them. One already gone ended on its own
// while the test ran, which is an error too.
func (s *SPIRE) Stop(ctx context.Context) error {
	var errs []error
	for _, id := range []*string{&s.HelperID, &s.AgentID, &s.ServerID} {
		if *id == "" {
			continue
		}
		out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "2", *id).CombinedOutput()
		switch {
		case err == nil:
		case strings.Contains(string(out), "No such container: "+*id):
			errs = append(errs, fmt.Errorf("spiretest: container %s ended before it was stopped", *id))
		default:
			errs = append(errs, fmt.Errorf("spiretest: docker stop %s: %v: %s", *id, err, strings.TrimSpace(string(out))))
			continue // still running: kept, so a second Stop reaches it
		}
		*id = ""
	}
	return errors.Join(errs...)
}

// SVID is the JWT-SVID the helper last wrote.
func (s *SPIRE) SVID() (string, error) {
	raw, err := os.ReadFile(s.SVIDPath)
	if err != nil {
		return "", fmt.Errorf("spiretest: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// BundleFileBytes is the bundle file as the helper wrote it.
func (s *SPIRE) BundleFileBytes() ([]byte, error) {
	raw, err := os.ReadFile(s.BundlePath)
	if err != nil {
		return nil, fmt.Errorf("spiretest: %w", err)
	}
	return raw, nil
}

// Bundle is the trust domain's JWT bundle the helper last wrote, as a JWK set
// of its JWT authorities. The helper (0.12.1) writes a JSON object of trust
// domain to the base64 of that set, whose keys carry no `use`; this decodes
// the one of TrustDomain.
func (s *SPIRE) Bundle() ([]byte, error) {
	raw, err := os.ReadFile(s.BundlePath)
	if err != nil {
		return nil, fmt.Errorf("spiretest: %w", err)
	}
	var byDomain map[string]jsontext.Value
	if err := json.Unmarshal(raw, &byDomain); err != nil {
		return nil, fmt.Errorf("spiretest: %s: %w", s.BundlePath, err)
	}
	value, ok := byDomain[s.TrustDomain]
	if !ok {
		return nil, fmt.Errorf("spiretest: %s holds no bundle of %s", s.BundlePath, s.TrustDomain)
	}
	var encoded string
	if err := json.Unmarshal(value, &encoded); err != nil {
		return nil, fmt.Errorf("spiretest: %s: the bundle of %s is not a base64 string: %w", s.BundlePath, s.TrustDomain, err)
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("spiretest: %s: %w", s.BundlePath, err)
	}
	var set struct {
		Keys []jsontext.Value `json:"keys"`
	}
	if err := json.Unmarshal(decoded, &set); err != nil || len(set.Keys) == 0 {
		return nil, fmt.Errorf("spiretest: %s: the bundle of %s is not a key set with a key: %v", s.BundlePath, s.TrustDomain, err)
	}
	return decoded, nil
}

// JWTAuthorities lists the server's JWT authorities as `spire-server
// localauthority jwt show` says them.
func (s *SPIRE) JWTAuthorities(ctx context.Context) (string, error) {
	out, err := s.server(ctx, "localauthority", "jwt", "show")
	return string(out), err
}

// PrepareJWTAuthority adds a new JWT key to the bundle, not yet signing, and
// returns its authority id.
func (s *SPIRE) PrepareJWTAuthority(ctx context.Context) (string, error) {
	out, err := s.server(ctx, "localauthority", "jwt", "prepare")
	if err != nil {
		return "", err
	}
	return authorityID(out)
}

// ActivateJWTAuthority makes a prepared authority the one that signs.
func (s *SPIRE) ActivateJWTAuthority(ctx context.Context, id string) error {
	_, err := s.server(ctx, "localauthority", "jwt", "activate", "-authorityID", id)
	return err
}

// TaintAndRevokeJWTAuthority retires an old authority: its key leaves the
// bundle.
func (s *SPIRE) TaintAndRevokeJWTAuthority(ctx context.Context, id string) error {
	if _, err := s.server(ctx, "localauthority", "jwt", "taint", "-authorityID", id); err != nil {
		return err
	}
	_, err := s.server(ctx, "localauthority", "jwt", "revoke", "-authorityID", id)
	return err
}

// ActiveJWTAuthority is the id of the JWT authority that signs now, as
// `spire-server localauthority jwt show` names it under "Active".
func (s *SPIRE) ActiveJWTAuthority(ctx context.Context) (string, error) {
	out, err := s.JWTAuthorities(ctx)
	if err != nil {
		return "", err
	}
	return authorityIn(out, "Active")
}

// authorityIn is the authority id of the section of `localauthority jwt show`
// whose heading begins with section: its indented lines alone, up to the
// next heading.
func authorityIn(out, section string) (string, error) {
	lines := strings.Split(out, "\n")
	for i, line := range lines {
		if !strings.HasPrefix(line, section) {
			continue
		}
		end := i + 1
		for end < len(lines) && strings.HasPrefix(lines[end], " ") {
			end++
		}
		return authorityID([]byte(strings.Join(lines[i+1:end], "\n")))
	}
	return "", fmt.Errorf("spiretest: no %q section in %q", section, out)
}

var authorityLine = regexp.MustCompile(`(?m)Authority ID:\s*([0-9A-Za-z]+)`)

func authorityID(out []byte) (string, error) {
	m := authorityLine.FindSubmatch(out)
	if m == nil {
		return "", fmt.Errorf("spiretest: no authority id in %q", out)
	}
	return string(m[1]), nil
}
