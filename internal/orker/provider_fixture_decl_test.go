package orker_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/image"
)

// The provider-image integration tests declare the Bash fixture through
// these, and TestFixtureDeclarations_PassTheBind holds each to the same
// parse and bind the Orker gives them, so a declaration the product refuses
// fails here in milliseconds rather than in a turn of the host's lock.

// The operation bounds the integration tests declare.
const (
	fixtureTimeout      = "20s" // declareFixture's
	misbehavingTimeout  = "2s"  // MisbehavingImage's: a hang is stopped soon
	heldProviderTimeout = "2m"  // the killed Orker's: in flight until the kill
)

// fixtureDoc is the providers document naming the fixture "fixture", with
// with: as given, in YAML block style.
func fixtureDoc(uses, network, timeout, with string) string {
	doc := "providers:\n  fixture:\n    type: image\n    uses: " + uses + "\n    audience: fixture\n    network: " + network + "\n    timeout: " + timeout + "\n"
	if with != "" {
		doc += "    with:\n"
		for _, line := range strings.Split(strings.TrimRight(with, "\n"), "\n") {
			doc += "      " + line + "\n"
		}
	}
	return doc
}

// parseFixture parses doc as an Orker does, and binds it with the call
// timeout ImageProviderHost binds with: the checks a bind makes are the
// declaration's.
func parseFixture(doc string) (*image.Provider, error) {
	set, err := provider.ParseWith([]byte(doc), map[string]provider.Type{"image": image.Type{}})
	if err != nil {
		return nil, err
	}
	p, ok := set.ByName("fixture")
	if !ok {
		return nil, errors.New("the document declares no provider \"fixture\"")
	}
	ip, ok := p.(*image.Provider)
	if !ok {
		return nil, errors.New("provider \"fixture\" is not an image")
	}
	return ip, nil
}

// heldProviderDoc is the killed Orker's declaration: the fixture hanging.
func heldProviderDoc(uses string) string {
	return fixtureDoc(uses, image.NetworkNone, heldProviderTimeout, "secrets:\n  app:\n    db: pw\nmode: hang\n")
}

// misbehavingDoc is MisbehavingImage's declaration in mode ("" for the
// ordinary one).
func misbehavingDoc(uses, mode string) string {
	with := "secrets:\n  app:\n    db: pw\n"
	if mode != "" {
		with += "mode: " + mode + "\n"
	}
	return fixtureDoc(uses, image.NetworkNone, misbehavingTimeout, with)
}

// TestFixtureDeclarations_PassTheBind: every declaration of the fixture an
// integration test makes parses and binds as the Orker would take it.
// (control: a bound the bind refuses is refused here too.)
func TestFixtureDeclarations_PassTheBind(t *testing.T) {
	const uses = "localhost:5001/orkstack-test/provider-bash@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	docs := map[string]string{
		"declareFixture, network default": fixtureDoc(uses, image.NetworkDefault, fixtureTimeout, "secrets: {}\nmode: reach\n"),
		"declareFixture, network none":    fixtureDoc(uses, image.NetworkNone, fixtureTimeout, ""),
		"the killed Orker's":              heldProviderDoc(uses),
	}
	for _, mode := range []string{"", "hang", "no-answer", "fail", "bad-seq"} {
		docs["MisbehavingImage, mode "+mode] = misbehavingDoc(uses, mode)
	}
	for name, doc := range docs {
		p, err := parseFixture(doc)
		if err == nil {
			err = p.Bind(nil, orker.ImageProviderCallTimeout)
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	over, err := parseFixture(fixtureDoc(uses, image.NetworkNone, "5m", ""))
	if err == nil {
		err = over.Bind(nil, orker.ImageProviderCallTimeout)
	}
	if err == nil {
		t.Error("a bound over four call timeouts bound: the check above proves nothing")
	}
}
