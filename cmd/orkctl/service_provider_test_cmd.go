package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/image"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// `orkctl service test --profile provider` (docs/PROVIDER_CONTRACT.md, "A
// provider in Bash, and orkctl service test"): a provider image run through
// the Orker's own runner, one container an operation, with a token signed by
// a key made for the test under issuer https://orkstack.invalid. It checks
// what a harness can, and cannot prove an image's behaviour at a real
// provider.

// providerTestIssuer is the issuer of the test's tokens: a name that resolves
// nowhere, so a token the test makes is accepted by no real provider.
const providerTestIssuer = "https://orkstack.invalid"

// providerTestName is the image's provider name in the test's declaration:
// a provider name is a secret-source scheme, so it is letters and digits.
const providerTestName = "servicetest"

// providerTestCallTimeout bounds one operation when the image's declaration
// sets none.
const providerTestCallTimeout = 30 * time.Second

type providerSuite struct {
	image, withFile, principal, tokenFile, locator string
	allowNetwork, keep                             bool

	pinned string
	checks []serviceCheck
}

func (s *providerSuite) add(name string, err error) bool {
	c := serviceCheck{Name: name, Result: "pass"}
	if err != nil {
		c.Result, c.Details = "fail", err.Error()
	}
	s.checks = append(s.checks, c)
	return err == nil
}

func (s *providerSuite) skip(name, why string) {
	s.checks = append(s.checks, serviceCheck{Name: name, Result: "skipped", Details: why})
}

// operations are the checks that ask the image something.
var operations = map[string]bool{"secret answers": true, "credential answers": true, "renew answers": true, "close answers": true}

func (s *providerSuite) report() *serviceTestReport {
	ok, asked := true, false
	for _, c := range s.checks {
		if c.Result == "fail" {
			ok = false
		}
		if operations[c.Name] && c.Result == "pass" {
			asked = true
		}
	}
	if ok && !asked {
		// A run that asked the image nothing proved nothing of it.
		s.checks = append(s.checks, serviceCheck{Name: "an operation answered", Result: "fail",
			Details: "no operation ran: give --locator for a secret, or an image that declares credentials"})
		ok = false
	}
	return &serviceTestReport{Image: s.image, Pinned: s.pinned, OK: ok, Checks: s.checks}
}

func (s *providerSuite) run(ctx context.Context) (*serviceTestReport, error) {
	resolution, err := dsl.NewResolver(os.Getenv("ORK_REGISTRY_AUTH_FILE")).Inspect(ctx, s.image, s.image)
	if err != nil {
		return nil, fmt.Errorf("%w\n\n`service test` runs the image the way an Orker will, by digest: push it first", err)
	}
	s.pinned = resolution.Image.GetPinned()
	iface, err := providerInterface(resolution.ServiceLabels)
	if !s.add("labels and interface", err) {
		return s.report(), nil
	}
	p, err := s.declare()
	if err != nil {
		return nil, err
	}
	rt := orker.NewDockerRuntime()
	if _, err := rt.Pull(ctx, orker.BindProbeImage); err != nil {
		return nil, fmt.Errorf("pull the holder's image %s: %w", orker.BindProbeImage, err)
	}
	work, err := os.MkdirTemp("", "orkctl-provider-test-")
	if err != nil {
		return nil, err
	}
	if !s.keep {
		defer os.RemoveAll(work)
	}
	// The token and the operations' files are kept in memory where the host
	// has a memory filesystem, and are removed whatever --keep says.
	storage, err := os.MkdirTemp(memoryDir(), "orkctl-provider-test-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(storage)
	host := orker.NewLocalImageProviders(rt, work, storage)
	if err := host.Bind(p, providerTestCallTimeout); err != nil {
		return nil, err
	}
	var logsMu sync.Mutex
	var logs []string
	host.OnLogs(func(stdout, stderr string) { logsMu.Lock(); logs = append(logs, stdout, stderr); logsMu.Unlock() })
	token, err := s.token()
	if err != nil {
		return nil, err
	}
	attempt := image.AttemptLog{
		Trace:    func(context.Context, string) error { return nil },
		Mask:     func(text string) string { return text },
		IsSecret: func(string) bool { return false },
	}
	who := provider.Attempt{Namespace: "default", RunID: "ork-service-test", TaskID: "service-test", Attempt: 1}
	session, err := p.Login(image.WithAttempt(ctx, attempt), s.principal, who, token)
	if !s.add("login opens", err) {
		return s.report(), nil
	}
	state, err := stateVolumes(ctx, host.OrkerID())
	if err == nil {
		err = expect(len(state) == 1, "%d state volumes carry ork.orker=%s; want 1", len(state), host.OrkerID())
	}
	s.add("state mount made for the login", err)

	var issued [][]byte
	keep := func(b provider.Bundle) {
		for name, body := range b.Files {
			if !b.Plain[name] {
				issued = append(issued, body)
			}
		}
	}
	switch {
	case !iface.Secrets:
		s.skip("secret answers", "the interface does not declare secrets")
	case s.locator == "":
		s.skip("secret answers", "no --locator to ask for")
	default:
		ref, err := p.Parse(provider.Ref{Kind: provider.KindSecret, Locator: s.locator})
		var v provider.Value
		if err == nil {
			v, err = session.Secret(ctx, ref)
		}
		if s.add("secret answers", err) {
			issued = append(issued, v.Bytes)
		}
	}
	var bundle provider.Bundle
	credentialOK := false
	if !iface.Credentials {
		s.skip("credential answers", "the interface does not declare credentials")
	} else {
		ref, err := p.Parse(provider.Ref{Kind: provider.KindCredential, Locator: s.locator, Name: "service-test"})
		if err == nil {
			bundle, err = session.Credential(ctx, ref)
		}
		if credentialOK = s.add("credential answers", err); credentialOK {
			keep(bundle)
		}
	}
	switch {
	case !iface.Renew:
		s.skip("renew answers", "the interface does not declare renew")
	case !credentialOK:
		s.skip("renew answers", "no credential to renew")
	default:
		renewed, err := session.Renew(ctx, bundle)
		if errors.Is(err, provider.ErrReissue) {
			err = nil
		}
		if s.add("renew answers", err) {
			keep(renewed)
		}
	}
	closeErr := session.Close(ctx)
	if iface.Close {
		s.add("close answers", closeErr)
	} else {
		s.skip("close answers", "the interface does not declare close")
	}
	left, err := stateVolumes(ctx, host.OrkerID())
	if err == nil {
		err = expect(len(left) == 0, "%d state volumes are left: %v", len(left), left)
	}
	s.add("state mount gone after close", err)
	logsMu.Lock()
	captured := strings.Join(logs, "\n")
	logsMu.Unlock()
	leaked := 0
	for _, v := range issued {
		if value := strings.TrimSpace(string(v)); len(value) >= 4 && strings.Contains(captured, value) {
			leaked++
		}
	}
	if len(issued) == 0 {
		s.skip("no issued value in the helper's logs", "nothing was issued to look for")
	} else {
		s.add("no issued value in the helper's logs", expect(leaked == 0, "%d of %d values issued appear in what the image printed", leaked, len(issued)))
	}
	return s.report(), nil
}

func expect(ok bool, format string, args ...any) error {
	if ok {
		return nil
	}
	return fmt.Errorf(format, args...)
}

// providerInterface reads a provider image's labels: provider/1, and the
// interface it must declare to be asked anything.
func providerInterface(labels map[string]string) (image.Interface, error) {
	v, err := eventsources.ReadProfileLabels(labels, eventsources.ProfileProvider)
	if err != nil {
		return image.Interface{}, err
	}
	if !v.HasInterface {
		return image.Interface{}, errors.New("the image declares no interface, so it answers no operation")
	}
	decl, err := eventsources.ParseServiceInterfaceLabel(v.Interface)
	if err != nil {
		return image.Interface{}, fmt.Errorf("its interface: %w", err)
	}
	if decl.GetProfile() != eventsources.ProfileProvider {
		return image.Interface{}, fmt.Errorf("its interface's profile is %q", decl.GetProfile())
	}
	d := decl.GetProvider()
	return image.Interface{Secrets: d.GetSecrets(), Credentials: d.GetCredentials(), Ciphertext: d.GetCiphertext(),
		Renew: d.GetRenew(), Close: d.GetClose(), Idempotent: d.GetIdempotent(), Params: d.GetParams()}, nil
}

// declare is the image as a deployment would declare it, with the test's
// audience, network none unless asked, and the --with-file settings.
func (s *providerSuite) declare() (*image.Provider, error) {
	network := image.NetworkNone
	if s.allowNetwork {
		network = image.NetworkDefault
	}
	doc := "providers:\n  " + providerTestName + ":\n    type: image\n    uses: " + s.pinned + "\n    audience: orkstack.invalid\n    network: " + network + "\n"
	if s.withFile != "" {
		raw, err := os.ReadFile(s.withFile)
		if err != nil {
			return nil, err
		}
		doc += "    with:\n"
		for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
			doc += "      " + line + "\n"
		}
	}
	set, err := provider.ParseWith([]byte(doc), map[string]provider.Type{"image": image.Type{}})
	if err != nil {
		return nil, fmt.Errorf("the image as a deployment would declare it: %w", err)
	}
	p, _ := set.ByName(providerTestName)
	return p.(*image.Provider), nil
}

// token is --token-file's token, or one signed by a key made for this run.
func (s *providerSuite) token() (provider.TokenSource, error) {
	if s.tokenFile != "" {
		raw, err := os.ReadFile(s.tokenFile)
		if err != nil {
			return nil, err
		}
		token := strings.TrimSpace(string(raw))
		return func(context.Context) (string, time.Duration, error) { return token, 10 * time.Minute, nil }, nil
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		return nil, err
	}
	return func(context.Context) (string, time.Duration, error) {
		var jti [8]byte
		if _, err := rand.Read(jti[:]); err != nil {
			return "", 0, err
		}
		now := time.Now()
		token, err := signer.Sign("JWT", map[string]any{"iss": providerTestIssuer, "sub": s.principal, "aud": "orkstack.invalid",
			"iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(), "jti": hex.EncodeToString(jti[:])})
		return token, 10 * time.Minute, err
	}, nil
}

// stateVolumes are the state volumes carrying the run's Orker label.
func stateVolumes(ctx context.Context, orkerID string) ([]string, error) {
	out, err := exec.CommandContext(ctx, dockerCLI(), "volume", "ls", "-q", "--filter", "label=ork.orker="+orkerID).Output()
	if err != nil {
		return nil, fmt.Errorf("the runtime's volumes could not be listed: %w", err)
	}
	var names []string
	for _, n := range strings.Fields(string(out)) {
		if strings.HasPrefix(n, "ork-state-") {
			names = append(names, n)
		}
	}
	return names, nil
}

// dockerCLI is the container CLI the runtime speaks through.
func dockerCLI() string {
	if bin := os.Getenv(orker.DockerBinVar); bin != "" {
		return bin
	}
	return "docker"
}

// memoryDir is a memory filesystem's directory where the host has one.
func memoryDir() string {
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		return "/dev/shm"
	}
	return ""
}
