package api_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestSubmit_IdentitySupportedOnlyRefuses: identity_supported and
// engine_attestor are the Orker's own report, so submit may refuse on them and
// nothing allows on them (e63-design.md §5, seam 8). An Orker that reports no
// support refuses the run POOL_NO_IDENTITY_SUPPORT, naming it, whatever
// attestor it reports; an Orker that reports support and any attestor admits
// nothing a grant refuses; and between two Orkers that report support, the
// attestor changes no decision.
func TestSubmit_IdentitySupportedOnlyRefuses(t *testing.T) {
	permitted := artifacts.Grant{Provider: "aws", Principal: "role/deploy", Orkflows: []string{"*"}}
	notPermitted := artifacts.Grant{Provider: "aws", Principal: "role/deploy", Orkflows: []string{"other"}}
	for _, tc := range []struct {
		name      string
		supported bool
		attestor  string
		grant     artifacts.Grant
		reason    string // "" admits
	}{
		{"supported, none", true, "none", permitted, ""},
		{"supported, unset", true, "", permitted, ""},
		{"supported, kubernetes", true, "kubernetes", permitted, ""},
		{"not supported, kubernetes", false, "kubernetes", permitted, engine.ReasonPoolNoIdentitySupport},
		{"not supported, spiffe", false, "spiffe", permitted, engine.ReasonPoolNoIdentitySupport},
		{"supported and attested, a grant that refuses", true, "kubernetes", notPermitted, provider.ReasonGrantNotPermitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orker := currentOrker("main-1", "main", 0)
			orker.IdentitySupported, orker.EngineAttestor = tc.supported, tc.attestor
			orker.Providers = []*orkstackv1.ProviderInfo{{Name: "aws", Type: "checked"}}
			if !tc.supported {
				orker.IdentityUnsupportedReason = "not attested"
			}
			w := newAdmissionWorld(t, admissionOptions{providers: checkedProviders(t), definitions: []*orkstackv1.Orkflow{credentialOrkflow("deployer")},
				fleet: fleetOf(orker), pools: livePools{poolQueue(t, "main"): 1},
				grants: map[string]artifacts.Grant{"deployer": tc.grant}})
			_, err := w.submit(t, "deploy", "")
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("submit: %v", err)
				}
				return
			}
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("%v; want FAILED_PRECONDITION %s", err, tc.reason)
			}
			if tc.reason == engine.ReasonPoolNoIdentitySupport && !strings.Contains(err.Error(), `"main-1"`) {
				t.Errorf("%v; want the Orker named", err)
			}
			if files := w.admissionFiles(t); len(files) != 0 || len(w.starter.startedRuns()) != 0 {
				t.Errorf("left %v and started %v", files, w.starter.startedRuns())
			}
		})
	}
}

// TestWarnUnattestedOrkers: an engine that boots at enforce warns, naming
// each Orker of an attested pool whose row is not attested (none, unknown,
// or one that could not be asked), and none of another pool
// (e63-design.md §5 step 7).
func TestWarnUnattestedOrkers(t *testing.T) {
	attested := currentOrker("gpu-1", "gpu", 0)
	attested.EngineAttestor = "kubernetes"
	static := currentOrker("gpu-2", "gpu", 0)
	static.EngineAttestor = "none"
	old := currentOrker("gpu-3", "gpu", 0)
	other := currentOrker("main-1", "main", 0)
	var logs bytes.Buffer
	svc := api.NewService(api.Config{Orkflows: engine.NewMemoryOrkflowStore(), Fleet: fleetOf(attested, static, old, other),
		Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	n, err := svc.WarnUnattestedOrkers(context.Background(), []string{"gpu"})
	if err != nil || n != 2 {
		t.Fatalf("WarnUnattestedOrkers = %d, %v; want 2", n, err)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "gpu-2") || !strings.Contains(out, "gpu-3") ||
		strings.Contains(out, "gpu-1") || strings.Contains(out, "main-1") {
		t.Fatalf("log = %s", out)
	}
}

// TestSubmit_RefusesAReservedAudience: at submit, an identity asking for a
// reserved audience is refused IDENTITY_AUDIENCE_RESERVED, invalid_argument,
// and leaves nothing behind (e63-design.md seam 7).
func TestSubmit_RefusesAReservedAudience(t *testing.T) {
	w := newAdmissionWorld(t, admissionOptions{definitions: []*orkstackv1.Orkflow{identityOrkflow()}, reserved: []string{"STS.amazonaws.com/"}})
	_, err := w.submit(t, "deploy", "")
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), identity.ReasonAudienceReserved) {
		t.Fatalf("submit = %v; want invalid_argument %s", err, identity.ReasonAudienceReserved)
	}
	if files := w.admissionFiles(t); len(files) != 0 || len(w.starter.startedRuns()) != 0 {
		t.Errorf("left %v and started %v", files, w.starter.startedRuns())
	}
}
