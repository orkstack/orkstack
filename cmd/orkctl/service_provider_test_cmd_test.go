package main

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestProviderInterface_Labels: service test reads a provider image's
// labels as the Orker does: provider/1 and its interface. An image carrying
// only revision 12's withdrawn label has no contract label, and an image of
// another profile, or with no interface, is refused, naming why.
func TestProviderInterface_Labels(t *testing.T) {
	iface := `{"schemaVersion":1,"profile":"provider","provider":{"secrets":true,"credentials":true,"renew":true,"close":true}}`
	got, err := providerInterface(map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "provider/1", eventsources.InterfaceLabel: iface})
	if err != nil || !got.Secrets || !got.Credentials || !got.Renew || !got.Close || got.Idempotent {
		t.Fatalf("providerInterface = %+v, %v", got, err)
	}
	for name, c := range map[string]struct {
		labels map[string]string
		want   string
	}{
		"revision 12's label only":          {map[string]string{"org.orkstack.provider.contract": "1"}, "SERVICE_CONTRACT_UNSUPPORTED"},
		"a source image":                    {map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "event-source/1"}, "SERVICE_PROFILE_UNSUPPORTED"},
		"no interface":                      {map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "provider/1"}, "declares no interface"},
		"a source's interface":              {map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "provider/1", eventsources.InterfaceLabel: `{"schemaVersion":1,"profile":"event-source"}`}, "profile"},
		"an interface that answers nothing": {map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "provider/1", eventsources.InterfaceLabel: `{"schemaVersion":1,"profile":"provider"}`}, "answers secrets, credentials or both"},
	} {
		if _, err := providerInterface(c.labels); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v; want one naming %q", name, err, c.want)
		}
	}
}
