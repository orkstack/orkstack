package api_test

import (
	"context"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestSubmitRun_AnIdentityWithNoLifeTakesTheDeployments: an identity that
// names no ttl_seconds, as the DSL allows, is admitted with the
// deployment's identity.token.ttl pinned in its set, so the mint and the
// record agree; one that names its life keeps it.
func TestSubmitRun_AnIdentityWithNoLifeTakesTheDeployments(t *testing.T) {
	def := identityOrkflow()
	def.Tasks[0].Identities = []*orkstackv1.IdentityRef{
		{Name: "aws", Audience: "sts.amazonaws.com"},
		{Name: "pinned", Audience: "sts.amazonaws.com", TtlSeconds: 900},
	}
	digested(def)
	w := newAdmissionWorld(t, admissionOptions{definitions: []*orkstackv1.Orkflow{def}})
	run, err := w.submit(t, "deploy", "")
	if err != nil {
		t.Fatalf("submit with an identity that names no life: %v", err)
	}
	ip := w.starter.startedPlans()[0].Identity
	read, err := w.records.ReadAdmission(context.Background(), artifacts.DefaultNamespace, run.GetId(), ip.AdmissionSHA256)
	if err != nil || read.Answer != artifacts.RecordFound {
		t.Fatalf("admission = %+v, %v", read, err)
	}
	set := read.Value.Sets[0].Identities
	if len(set) != 2 || set[0].TTLSeconds != 3600 || set[1].TTLSeconds != 900 {
		t.Fatalf("admitted identities %+v; want aws at the deployment's 3600 and pinned at its own 900", set)
	}
	if read.Value.TokenTTL != 3600 {
		t.Fatalf("the admission's token ttl = %d", read.Value.TokenTTL)
	}
}

// TestSubmitRun_TheDeploymentsTokenLifeIsTheOneAdmitted: an identity that
// names no life takes identity.token.ttl as the deployment sets it, and an
// engine wired with none takes the default, an hour: never none.
func TestSubmitRun_TheDeploymentsTokenLifeIsTheOneAdmitted(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  time.Duration
		want int32
	}{{"set to two hours", 2 * time.Hour, 7200}, {"unset", 0, 3600}} {
		t.Run(tc.name, func(t *testing.T) {
			def := identityOrkflow()
			def.Tasks[0].Identities = []*orkstackv1.IdentityRef{{Name: "aws", Audience: "sts.amazonaws.com"}}
			digested(def)
			w := newAdmissionWorld(t, admissionOptions{definitions: []*orkstackv1.Orkflow{def}, tokenTTL: tc.set})
			run, err := w.submit(t, "deploy", "")
			if err != nil {
				t.Fatalf("submit: %v", err)
			}
			ip := w.starter.startedPlans()[0].Identity
			read, err := w.records.ReadAdmission(context.Background(), artifacts.DefaultNamespace, run.GetId(), ip.AdmissionSHA256)
			if err != nil || read.Answer != artifacts.RecordFound {
				t.Fatalf("admission = %+v, %v", read, err)
			}
			if got := read.Value.Sets[0].Identities[0].TTLSeconds; got != tc.want || read.Value.TokenTTL != tc.want || ip.TokenTTLSeconds != tc.want {
				t.Fatalf("admitted life %d, token ttl %d, plan %d; want %d", got, read.Value.TokenTTL, ip.TokenTTLSeconds, tc.want)
			}
		})
	}
}
