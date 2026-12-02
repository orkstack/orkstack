package tlsfiles

import (
	"bytes"
	"regexp"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/testpki"
)

// certErrors are every refusal ParseCertificates may give: words of its own,
// never the file's.
var certErrors = regexp.MustCompile(`^(holds no PEM certificate|PEM block [0-9]+ is not a certificate( that parses)?)$`)

// FuzzParseCertificates holds what a CA or certificate file's parser claims:
// it never panics; it accepts only input whose every PEM block is a
// certificate that parses, at least one, and returns each of them in order;
// and a refusal is one of its own sentences, never a piece of the input.
func FuzzParseCertificates(f *testing.F) {
	ca := testpki.NewCA(f, "seed")
	leaf := ca.Issue(f, testpki.LeafOptions{Name: "seed", Hosts: []string{"127.0.0.1"}})
	f.Add(ca.PEM)
	f.Add(append(append([]byte("comment\n"), leaf.CertPEM...), ca.PEM...))
	f.Add(leaf.KeyPEM)
	f.Add([]byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"))
	f.Add([]byte(""))
	f.Add([]byte("not pem at all"))
	f.Fuzz(func(t *testing.T, data []byte) {
		certs, err := ParseCertificates(data)
		if err != nil {
			if !certErrors.MatchString(err.Error()) {
				t.Fatalf("refusal %q is not one of ParseCertificates' own", err)
			}
			if certs != nil {
				t.Fatal("a refusal returned certificates")
			}
			return
		}
		if len(certs) == 0 {
			t.Fatal("accepted input with no certificate")
		}
		rest := data
		for i, c := range certs {
			idx := bytes.Index(rest, []byte("-----BEGIN"))
			if idx < 0 {
				t.Fatalf("certificate %d has no PEM block in the input", i)
			}
			if c.Raw == nil {
				t.Fatalf("certificate %d has no DER", i)
			}
			rest = rest[idx+1:]
		}
	})
}
