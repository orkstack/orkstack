package api

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// keyStarts is the start record and admission a release reads: run ork-1,
// an engine's start, whose task build runs at pool main.
type keyStarts struct {
	adm artifacts.Admission
	sha string
}

func (k keyStarts) Describe(context.Context, string, string) (identity.ExecutionFacts, error) {
	return identity.ExecutionFacts{}, errors.New("not asked")
}

func (k keyStarts) ReadAdmission(_ context.Context, _, runID, sha string) (artifacts.RecordRead[artifacts.Admission], error) {
	if runID == k.adm.RunID && sha == k.sha {
		return artifacts.RecordRead[artifacts.Admission]{Answer: artifacts.RecordFound, Value: k.adm}, nil
	}
	return artifacts.RecordRead[artifacts.Admission]{Answer: artifacts.RecordNone}, nil
}

func (k keyStarts) ReadChain(context.Context, string, string) (artifacts.RecordRead[artifacts.Chain], error) {
	return artifacts.RecordRead[artifacts.Chain]{Answer: artifacts.RecordFound, Value: artifacts.Chain{FirstExecutionID: "e1", AdmissionSHA256: k.sha}}, nil
}

func (keyStarts) CompleteChain(context.Context, string, string, artifacts.Chain) error {
	return errors.New("a key request writes no chain record")
}

func (keyStarts) FirstStartAdmission(context.Context, string, string) (string, error) { return "", nil }

func keyService(t *testing.T, roles []*orkstackv1.Role, bindings ...*orkstackv1.Binding) (*Service, *payloadcrypt.Key, *artifacts.MemoryAuditStore) {
	t.Helper()
	adm := artifacts.Admission{RunID: "ork-1", Namespace: "payments", Orkflow: "deploy", OrkflowVersion: "1",
		DefinitionDigest: strings.Repeat("d", 64), Starter: artifacts.Starter{Kind: artifacts.StarterEngine},
		Origin: artifacts.AdmittedOrigin{Kind: "submit"}, Nonce: strings.Repeat("0f", 16), AdmittedAt: time.Now().UTC(),
		EngineBuild: "b7", SubjectFormat: artifacts.SubjectFormatOrk, SpecVersion: 1, NamespaceID: "ns_default", OrkflowID: "of_1",
		Tasks: map[string]artifacts.AdmittedTask{"build": {Pool: "main", SpecSHA256: strings.Repeat("a", 64)}}}
	_, sha, err := artifacts.EncodeAdmission(adm)
	if err != nil {
		t.Fatal(err)
	}
	key, err := payloadcrypt.NewKey(bytes.Repeat([]byte{6}, payloadcrypt.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	audits := artifacts.NewMemoryAuditStore()
	release := &identity.KeyRelease{
		Describe: func(context.Context, string) (identity.ExecutionFacts, error) {
			return identity.ExecutionFacts{WorkflowID: "ork-1", Open: true, ExecutionID: "e2", FirstExecutionID: "e1",
				Pending: []identity.PendingAttempt{{ActivityID: "ork/build", Started: true, Attempt: 1, LastWorker: "orker-1", StartedAt: time.Now()}}}, nil
		},
		Starts: keyStarts{adm: adm, sha: sha},
		RunKey: func(context.Context, string) (identity.RunKey, error) {
			return identity.RunKey{Key: key, Namespace: "payments", AdmissionSHA256: sha}, nil
		},
	}
	s := NewService(Config{AuditStore: audits, PayloadKeyRelease: release})
	a, _ := accessFor(t, authn.ModeEnforce, roles, bindings...)
	s.access = a
	return s, key, audits
}

func keyRefusals(t *testing.T, audits *artifacts.MemoryAuditStore) int {
	t.Helper()
	page, err := audits.ListAuditRecords(context.Background(), artifacts.AuditQuery{Limit: 100, Until: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, r := range page.Records {
		if r.GetAction() == "payload.key.refused" {
			if r.GetNamespace() != "payments" && !strings.Contains(r.GetDetail(), "names no Orker") {
				t.Fatalf("a denial was recorded under %q, not the run's namespace", r.GetNamespace())
			}
			if strings.Contains(r.GetDetail(), "\x06\x06\x06") {
				t.Fatal("an audit record holds the key")
			}
			n++
		}
	}
	return n
}

// TestGetPayloadKey: a run's key is released only in enforce mode, to a
// credential that names an Orker holding an attempt of the run, with
// payload.key.use at the pool the run's admission gives that task, never at
// another; a denial writes one payload.key.refused record and no key.
func TestGetPayloadKey(t *testing.T) {
	use := []*orkstackv1.Role{{Name: "keys", Permissions: []string{"payload.key.use"}}}
	at := func(scope string) *orkstackv1.Binding {
		return &orkstackv1.Binding{Name: "b", Role: "keys", Scope: scope, Subjects: []string{"serviceaccount:orker-1"}}
	}
	other := &authn.Principal{Kind: authn.KindService, ID: "serviceaccount:orker-1", Issuer: "serviceaccount", Method: authn.MethodServiceAccount, OrkerID: "orker-2"}
	for _, tc := range []struct {
		name    string
		binding *orkstackv1.Binding
		ctx     context.Context
		code    connect.Code // 0 releases
		reason  string
		audited int
	}{
		{"use at the task's pool", at("pool:main"), asOrker(authn.ModeEnforce, anOrker), 0, "", 0},
		{"use at the deployment", at("deployment"), asOrker(authn.ModeEnforce, anOrker), 0, "", 0},
		{"use at another pool", at("pool:gpu"), asOrker(authn.ModeEnforce, anOrker), connect.CodePermissionDenied, "", 1},
		{"observe mode", at("pool:main"), asOrker(authn.ModeObserve, anOrker), connect.CodeFailedPrecondition, identity.ReasonEngineRefused, 0},
		{"an Orker that holds no attempt", at("pool:main"), asOrker(authn.ModeEnforce, other), connect.CodeFailedPrecondition, identity.ReasonAttemptNotHeld, 0},
		{"a credential naming no Orker", at("pool:main"), asOrker(authn.ModeEnforce, &authn.Principal{Kind: authn.KindService, ID: "serviceaccount:x", Issuer: "serviceaccount", Method: authn.MethodServiceAccount}),
			connect.CodeFailedPrecondition, identity.ReasonEngineRefused, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, key, audits := keyService(t, use, tc.binding)
			// An Orker sends no namespace: the run's own is asked for.
			resp, err := s.GetPayloadKey(tc.ctx, connect.NewRequest(&orkstackv1.GetPayloadKeyRequest{RunId: "ork-1"}))
			if tc.code == 0 {
				if err != nil || !bytes.Equal(resp.Msg.GetKey(), key.Bytes()) || resp.Msg.GetAlgorithm() != artifacts.PayloadKeyAlgorithm || resp.Msg.GetKeepSeconds() != payloadKeyKeep {
					t.Fatalf("GetPayloadKey = %v, %v; want the run's key", resp, err)
				}
				return
			}
			if connect.CodeOf(err) != tc.code || (tc.reason != "" && !strings.Contains(err.Error(), tc.reason)) || resp != nil {
				t.Fatalf("err = %v, want %s %s and no key", err, tc.code, tc.reason)
			}
			if got := keyRefusals(t, audits); got != tc.audited {
				t.Fatalf("audit records = %d, want %d", got, tc.audited)
			}
		})
	}
}

// No pool to ask at is never a permission.
func TestMayUseKey_NoPoolIsNoPermission(t *testing.T) {
	use := []*orkstackv1.Role{{Name: "keys", Permissions: []string{"payload.key.use"}}}
	s, _, _ := keyService(t, use, &orkstackv1.Binding{Name: "b", Role: "keys", Scope: "deployment", Subjects: []string{"serviceaccount:orker-1"}})
	for _, pools := range [][]string{nil, {""}} {
		if err := s.mayUseKey(context.Background(), anOrker, pools); err == nil {
			t.Fatalf("pools %q: allowed", pools)
		}
	}
}

// A namespace the caller sent is recorded only once it is a namespace: a refusal
// that comes before the request is validated (here, a credential naming no
// Orker) never writes the raw text into the audit record or the log.
func TestGetPayloadKey_AnInvalidNamespaceNeverReachesTheAuditRecord(t *testing.T) {
	use := []*orkstackv1.Role{{Name: "keys", Permissions: []string{"payload.key.use"}}}
	s, _, audits := keyService(t, use, &orkstackv1.Binding{Name: "b", Role: "keys", Scope: "pool:main", Subjects: []string{"serviceaccount:x"}})
	ctx := asOrker(authn.ModeEnforce, &authn.Principal{Kind: authn.KindService, ID: "serviceaccount:x", Issuer: "serviceaccount", Method: authn.MethodServiceAccount})
	const raw = "evil\nnamespace-x"
	var logged bytes.Buffer
	s.logger = slog.New(slog.NewTextHandler(&logged, nil))
	_, err := s.GetPayloadKey(ctx, connect.NewRequest(&orkstackv1.GetPayloadKeyRequest{RunId: "ork-1", Namespace: raw}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
	}
	page, lerr := audits.ListAuditRecords(context.Background(), artifacts.AuditQuery{Limit: 100, Until: time.Now().Add(time.Hour)})
	if lerr != nil {
		t.Fatal(lerr)
	}
	found := false
	for _, r := range page.Records {
		if r.GetAction() != "payload.key.refused" {
			continue
		}
		found = true
		if strings.Contains(r.GetNamespace(), "evil") || strings.ContainsAny(r.GetDetail(), "\n") {
			t.Fatalf("the audit record's key holds the unvalidated namespace, or its detail an unescaped one: %q / %q", r.GetNamespace(), r.GetDetail())
		}
		if want := `(claimed namespace "evil\nnamespace-x")`; !strings.Contains(r.GetDetail(), want) {
			t.Fatalf("the audit detail %q does not carry %s", r.GetDetail(), want)
		}
	}
	if !found {
		t.Fatal("no payload.key.refused record was written")
	}
	if !strings.Contains(logged.String(), `claimed namespace \"evil\\nnamespace-x\"`) {
		t.Fatalf("the warning does not carry the claimed namespace: %s", logged.String())
	}
}
