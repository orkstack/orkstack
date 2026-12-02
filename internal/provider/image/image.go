// Package image is the "image" provider type: a provider is an OCI image the
// deployment's configuration names by digest, which an Orker runs one
// container an operation under the provider profile of the Orker Service
// Contract (docs/PROVIDER_CONTRACT.md). It is the closed registry's third
// type beside "aws" and "vault"; the dispatcher and the refresh engine drive
// it through the same interface and do not know which type they drive.
//
// Nothing here runs a container: an Orker binds a Runner (Bind), which
// starts each operation's container in the service sandbox, and ork, which
// only parses and describes a declaration, binds none.
package image

import (
	"fmt"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/quantity"
)

// The name of the type and of its login credentials in a policy string
// ("<provider>:login:<principal>").
const (
	typeName    = "image"
	loginScheme = "login"
)

// The profile's limits (provider-contract.md §7), written into each
// operation's service.json.
const (
	MaxFiles       = 16
	MaxFileBytes   = 1 << 20
	MaxResultBytes = 16 << 10
	MaxStateBytes  = 1 << 20
	// StopSeconds is the bound of a stop: a hung operation, and a close.
	StopSeconds = 10
	// AnswerBytes is the answer filesystem: sixteen files and result.json,
	// each written once, so nothing counts twice (provider-contract.md §7).
	AnswerBytes = MaxFiles*MaxFileBytes + MaxResultBytes
	// AnswerInodes is the answer filesystem's inode count: its files, the
	// lane's directories and tmp/ (provider-contract.md §7).
	AnswerInodes = 80
)

// The bounds of a declaration.
const (
	defaultCPU         = "0.25"
	defaultMemory      = "128Mi"
	defaultMaxLifetime = 12 * time.Hour
	minMaxLifetime     = time.Minute
	maxMaxLifetime     = 30 * 24 * time.Hour
	minTimeout         = time.Second
	maxTimeout         = 10 * time.Minute
	// unbounded is max_lifetime's word for a credential that never expires.
	unbounded = "unbounded"
)

// Network modes a provider image may run under (AGENTS.md §6): "default" is
// a network of its own for each operation's container, never the runtime's
// shared one (provider-contract.md §2).
const (
	NetworkDefault = "default"
	NetworkNone    = "none"
)

// Type is the "image" provider type.
type Type struct{}

func (Type) Name() string { return typeName }

// New reads a declaration. It does no I/O: the image's labels are read by
// digest by whoever needs them, once.
func (Type) New(name string, c *provider.Config) (provider.Provider, error) {
	p := &Provider{name: name, network: NetworkDefault, cpu: defaultCPU, memory: defaultMemory, maxLifetime: defaultMaxLifetime}
	if uses, ok := c.String("uses"); !ok {
		c.Errorf("uses", "is required: the image, by digest")
	} else if ref, err := dsl.ParseReference(uses); err != nil {
		c.Errorf("uses", "%v", err)
	} else if ref.Digest == "" || ref.Tag != "" {
		c.Errorf("uses", "is %q; a provider image is named by digest (name@sha256:…), never by a tag: the configuration is the pin", uses)
	} else {
		p.image = uses
	}
	if audience, ok := c.String("audience"); !ok || audience == "" {
		c.Errorf("audience", "is required: the aud of the token the image is given")
	} else {
		p.audience = audience
	}
	if node, ok := c.Node("with"); ok {
		with, err := dsl.AuthoredJSON(node, "with")
		if _, object := with.(map[string]any); err == nil && !object {
			err = fmt.Errorf("with is a mapping of the image's settings")
		}
		if err != nil {
			c.Errorf("with", "%v", err)
		} else {
			p.with = with.(map[string]any)
		}
	}
	if network, ok := c.String("network"); ok {
		if network != NetworkDefault && network != NetworkNone {
			c.Errorf("network", "is %q; it is %s or %s", network, NetworkDefault, NetworkNone)
		}
		p.network = network
	}
	if res, ok := c.StringMap("resources"); ok {
		for key, value := range res {
			switch key {
			case "cpu":
				if v, err := quantity.ParseCPU(value); err != nil || v <= 0 {
					c.Errorf("resources", "cpu %q is not a positive cpu quantity", value)
				}
				p.cpu = value
			case "memory":
				p.memory = value
			default:
				c.Errorf("resources", "has %q; it holds cpu and memory", key)
			}
		}
	}
	if memory, err := quantity.ParseMemory(p.memory); err != nil {
		c.Errorf("resources", "memory %q is not a memory quantity", p.memory)
	} else if floor := float64(AnswerBytes + MaxStateBytes); memory < floor {
		// The answer filesystem and the state mount are charged to the
		// helper's memory (provider-contract.md §2, §7).
		c.Errorf("resources", "memory %s does not cover the answer filesystem and the state mount, %d bytes", p.memory, AnswerBytes+MaxStateBytes)
	}
	if d, ok := c.Duration("timeout", minTimeout, maxTimeout); ok {
		p.timeout = d
	}
	if raw, ok := c.String("max_lifetime"); ok {
		if raw == unbounded {
			p.maxLifetime = 0
		} else if d, err := time.ParseDuration(raw); err != nil || d < minMaxLifetime || d > maxMaxLifetime {
			c.Errorf("max_lifetime", "is %q; it is a duration from %s to %s, or %s", raw, minMaxLifetime, maxMaxLifetime, unbounded)
		} else {
			p.maxLifetime = d
		}
	}
	return p, nil
}

// Provider is one declared provider image.
type Provider struct {
	name, audience, image string
	with                  map[string]any
	network, cpu, memory  string
	// timeout is one operation's bound; zero is the Orker's call timeout.
	timeout time.Duration
	// maxLifetime bounds what an answer may say a credential lives; zero
	// is "unbounded".
	maxLifetime time.Duration
	runner      Runner
}

var _ provider.Provider = (*Provider)(nil)

func (p *Provider) Name() string        { return p.name }
func (p *Provider) Type() string        { return typeName }
func (p *Provider) Audience() string    { return p.audience }
func (p *Provider) LoginScheme() string { return loginScheme }

// Image is the image, by digest.
func (p *Provider) Image() string { return p.image }

// With is the image's own settings, as JSON values (config.json).
func (p *Provider) With() map[string]any { return p.with }

// Network is "default" or "none".
func (p *Provider) Network() string { return p.network }

// Resources are the helper's request.
func (p *Provider) Resources() (cpu, memory string) { return p.cpu, p.memory }

// Timeout is one operation's bound, zero for the Orker's call timeout.
func (p *Provider) Timeout() time.Duration { return p.timeout }

// MaxLifetime bounds a credential's reported life; zero is unbounded.
func (p *Provider) MaxLifetime() time.Duration { return p.maxLifetime }

// Unbounded reports max_lifetime: unbounded.
func (p *Provider) Unbounded() bool { return p.maxLifetime == 0 }

// Describe is what an operator may be shown: the image and its network.
func (p *Provider) Describe() provider.Description {
	lifetime := unbounded
	if !p.Unbounded() {
		lifetime = p.maxLifetime.String()
	}
	return provider.Description{Type: typeName, Audience: p.audience,
		Fields: map[string]string{"image": p.image, "network": p.network, "max_lifetime": lifetime}}
}

// Parse checks a reference by the fixed grammar every image provider's
// references follow (provider-contract.md §3): Parse cannot run a
// container, so it holds a locator to provider.ValidLocator and a
// credential's params to their shape. What the image's interface says it
// answers (secrets, credentials, ciphertext, params) is checked by whoever
// reads its label.
func (p *Provider) Parse(ref provider.Ref) (provider.Parsed, error) {
	if err := provider.ValidParamsShape(ref.Params); err != nil {
		return provider.Parsed{}, err
	}
	switch ref.Kind {
	case provider.KindSecret:
		if len(ref.Params) > 0 {
			return provider.Parsed{}, fmt.Errorf("a secret of provider %s takes no params", p.name)
		}
	case provider.KindCredential:
		if len(ref.Ciphertext) > 0 {
			return provider.Parsed{}, fmt.Errorf("a credential of provider %s takes no ciphertext", p.name)
		}
		if ref.Locator == "" {
			return provider.Parsed{Ref: ref}, nil
		}
	default:
		return provider.Parsed{}, fmt.Errorf("provider %s has no reference of kind %s", p.name, ref.Kind)
	}
	if err := provider.ValidLocator(ref.Locator); err != nil {
		return provider.Parsed{}, err
	}
	return provider.Parsed{Ref: ref}, nil
}
