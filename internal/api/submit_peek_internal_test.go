package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/archive"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/consent"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// fixedLifeClaimer is a claimer whose one bound key has the life a test sets:
// ClaimHeadLife reports it, and the read error is scripted. Other claimer
// methods are unused by these tests.
type fixedLifeClaimer struct {
	IdempotencyClaimer
	at, earliestFree, freeBy time.Time
	lifeErr                  error
}

func (c *fixedLifeClaimer) DescribeClaimHead(context.Context, string, string) (engine.ClaimDescription, error) {
	return engine.ClaimDescription{WorkflowID: "wf", Execution: "exec-1", Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, StartTime: c.at}, nil
}
func (c *fixedLifeClaimer) QueryClaimLife(context.Context, string, string) (engine.ClaimLife, error) {
	return c.ClaimHeadLife(context.Background(), "", "")
}
func (c *fixedLifeClaimer) ClaimHeadLife(context.Context, string, string) (engine.ClaimLife, error) {
	if c.lifeErr != nil {
		return engine.ClaimLife{}, c.lifeErr
	}
	at := c.at
	life := engine.ClaimLife{Attached: true, AttachedAt: &at, TTL: engine.DefaultClaimTTL, ClaimGrace: 5 * time.Minute,
		ClaimedAt: at, EarliestFree: c.earliestFree, FreeBy: c.freeBy}
	return life, nil
}

// refusalOfRule is one error per refusalTypes entry, so the table can hold
// every type the classifier knows to one answer.
func refusalOfRule(name string) (error, bool) {
	switch name {
	case "engine.AdmissionRefusedError":
		return &engine.AdmissionRefusedError{Namespace: "default", Reason: engine.AdmissionHeld,
			Hold: &orkstackv1.NamespaceHold{Reason: "operator hold"}}, true
	case "api.busyRefusal":
		return busy(errors.New("full")), true
	case "api.limitReached":
		return &limitReached{strategy: "refuse", key: "k", err: errors.New("full")}, true
	case "api.checkUnavailable":
		return &checkUnavailable{err: errors.New("no gate")}, true
	case "engine.PoolEmptyError":
		return &engine.PoolEmptyError{Pool: "main"}, true
	case "engine.PoolNoPinHostError":
		return &engine.PoolNoPinHostError{Pool: "main"}, true
	case "engine.PoolUnreachableError":
		return &engine.PoolUnreachableError{Pool: "main", Err: errors.New("down")}, true
	case "engine.PoolNoEachSupportError":
		return &engine.PoolNoEachSupportError{Pool: "main"}, true
	case "engine.PoolNoCacheSupportError":
		return &engine.PoolNoCacheSupportError{Pool: "main"}, true
	case "engine.PoolNoJoinSupportError":
		return &engine.PoolNoJoinSupportError{Pool: "main"}, true
	case "engine.PoolNoSecretMaskingError":
		return &engine.PoolNoSecretMaskingError{Pool: "main"}, true
	case "engine.PoolNoAttemptOrdinalsError":
		return &engine.PoolNoAttemptOrdinalsError{Pool: "main"}, true
	case "engine.PoolNoIdentitySupportError":
		return &engine.PoolNoIdentitySupportError{Pool: "main"}, true
	case "engine.PoolNoPayloadEncryptionError":
		return &engine.PoolNoPayloadEncryptionError{Pool: "main"}, true
	case "engine.PoolNoProviderError":
		return &engine.PoolNoProviderError{Pool: "main"}, true
	case "engine.ProfileUnavailableError":
		return &engine.ProfileUnavailableError{Pool: "main", Profile: "gpu"}, true
	case "engine.ProfileMismatchError":
		return &engine.ProfileMismatchError{Pool: "main", Profile: "gpu"}, true
	case "engine.ProfileKindUnsupportedError":
		return &engine.ProfileKindUnsupportedError{Pool: "main", Profile: "gpu", Kind: "gpu"}, true
	case "engine.PoolNotAllowedError":
		return &engine.PoolNotAllowedError{Pool: "main"}, true
	case "engine.PinPoolMismatchError":
		return &engine.PinPoolMismatchError{}, true
	case "engine.SecretNotAllowedError":
		return &engine.SecretNotAllowedError{}, true
	case "engine.PoolResourcesUnsatisfiableError":
		return &engine.PoolResourcesUnsatisfiableError{Pool: "main", Task: "t"}, true
	case "engine.DevicesNotAProfileError":
		return &engine.DevicesNotAProfileError{Pool: "main", Task: "t", Profile: "p"}, true
	case "engine.GPUWithoutGPUProfileError":
		return &engine.GPUWithoutGPUProfileError{Pool: "main", Task: "t", GPU: 1}, true
	case "engine.ForeignSecretsUnboundedError":
		return &engine.ForeignSecretsUnboundedError{}, true
	case "authz.NotSharedError":
		return &authz.NotSharedError{}, true
	case "task.ErrInvalidPool":
		return fmt.Errorf("pool: %w", task.ErrInvalidPool), true
	case "identity.AudienceNotPermittedError":
		return &identity.AudienceNotPermittedError{}, true
	case "identity.AudienceReservedError":
		return &identity.AudienceReservedError{}, true
	case "identity.SubjectTooLongError":
		return &identity.SubjectTooLongError{Err: errors.New("long")}, true
	case "identity.GrantRefusedError":
		return &identity.GrantRefusedError{Reason: "GRANT_NOT_DEFINED"}, true
	case "task.ImagePolicyRefusal":
		return &task.ImagePolicyRefusal{Code: task.ReasonImageNotPermitted}, true
	case "eventsources.Error":
		return &eventsources.Error{Reason: eventsources.ReasonMappingInvalid}, true
	case "consent.ErrChildMissing":
		return fmt.Errorf("asks: %w", consent.ErrChildMissing), true
	}
	return nil, false
}

// TestClaimProtocolRefusalAnswers: the new claim-protocol refusal answers
// carry their machine-readable code and same-key / new-key guidance, never a
// keyless free-by instant or a leaked address.
func TestClaimProtocolRefusalAnswers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		wantCode connect.Code
		wantText []string
	}{
		{"start pending", errKeyStartPending("k", "ork-1"), connect.CodeUnavailable,
			[]string{"IDEMPOTENCY_START_PENDING", `idempotency key "k"`, `run "ork-1"`, "submit again under the same key for the same run ID"}},
		{"held while claiming", errKeyHeldClaiming("k", "sealing"), connect.CodeUnavailable,
			[]string{"IDEMPOTENCY_KEY_HELD", `idempotency key "k"`, "sealing", "submit again under the same key"}},
		{"held by another owner", errKeyHeldByOwner(), connect.CodeUnavailable,
			[]string{"IDEMPOTENCY_KEY_HELD", "another caller's active claim", "use another key or retry later"}},
		{"retired", retiredRefusal("k", "terminated"), connect.CodeFailedPrecondition,
			[]string{"IDEMPOTENCY_KEY_RETIRED", `idempotency key "k"`, "use another key"}},
		{"reset", retiredRefusal("k", "reset"), connect.CodeInternal,
			[]string{"CLAIM_RESET", `idempotency key "k"`, "use another key"}},
		{"slot table full", errSlotTableFull("k"), connect.CodeUnavailable,
			[]string{"IDEMPOTENCY_KEY_HELD", "128 slots", "use another key"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := connect.CodeOf(tc.err); got != tc.wantCode {
				t.Fatalf("code = %v, want %v: %v", got, tc.wantCode, tc.err)
			}
			text := tc.err.Error()
			for _, want := range tc.wantText {
				if !strings.Contains(text, want) {
					t.Errorf("answer %q does not carry %q", text, want)
				}
			}
			for _, leak := range redactionLeaks {
				if strings.Contains(text, leak) {
					t.Errorf("answer names %q: %q", leak, text)
				}
			}
		})
	}

	t.Run("protocol unavailable", func(t *testing.T) {
		s := quietService(Config{})
		err := s.claimProtocolUnavailable("the claim protocol record is not active", errRedaction)
		if got := connect.CodeOf(err); got != connect.CodeUnavailable {
			t.Fatalf("code = %v, want unavailable", got)
		}
		for _, want := range []string{"CLAIM_PROTOCOL_UNAVAILABLE", "the claim protocol record is not active", "claim-head-1"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("answer %q does not carry %q", err.Error(), want)
			}
		}
		assertRedacted(t, err, connect.CodeUnavailable)
	})

	t.Run("head unreadable", func(t *testing.T) {
		s := quietService(Config{})
		err := s.claimHeadUnreadable("k", errRedaction)
		for _, want := range []string{"IDEMPOTENCY_HEAD_UNREADABLE", `idempotency key "k"`, "do not edit the claim head record"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("answer %q does not carry %q", err.Error(), want)
			}
		}
		assertRedacted(t, err, connect.CodeInternal)
	})
}

// TestRefusalSentence_NamesEveryKindAndNoAddress: every kind of refusal gets
// a sentence naming its code or wait cause, derived from the verdict and
// never carrying a cluster, store or workflow address.
func TestRefusalSentence_NamesEveryKindAndNoAddress(t *testing.T) {
	leaky := func(err error) error { return fmt.Errorf("%s: %w", errRedaction, err) }
	for name, tc := range map[string]struct {
		err   error
		names string
	}{
		"hold": {&engine.AdmissionRefusedError{Namespace: "default", Reason: engine.AdmissionHeld,
			Hold: &orkstackv1.NamespaceHold{Reason: errRedaction.Error()}}, string(engine.AdmissionHeld)},
		"budget unmeasurable": {&engine.AdmissionRefusedError{Namespace: "default", Reason: engine.AdmissionBudgetUnmeasurable,
			Unmeasured: errRedaction}, string(engine.AdmissionBudgetUnmeasurable)},
		"wait pool":                {poolPlanError(&engine.PoolEmptyError{Pool: "main"}), "POOL"},
		"wait rollout":             {poolPlanError(&engine.PoolNoEachSupportError{Pool: "main"}), "ROLLOUT"},
		"wait outage":              {poolPlanError(&engine.PoolUnreachableError{Pool: "main", Err: errRedaction}), "OUTAGE"},
		"wait timeout":             {leaky(context.DeadlineExceeded), "TIMEOUT"},
		"store refused":            {outage(fmt.Errorf("get: %w", s3Status(403))), "STORE_REFUSED"},
		"cluster refused":          {outage(serviceerrorPermissionDeniedForTest()), "CLUSTER_REFUSED"},
		"source gone":              {markConnectRefusal(connect.NewError(connect.CodeNotFound, errRedaction), refusalReject, "SOURCE_RUN_GONE"), "SOURCE_RUN_GONE"},
		"input dropped":            {refused(refusalReject, "SOURCE_INPUT_DROPPED", errRedaction), "SOURCE_INPUT_DROPPED"},
		"shared root":              {sharedRootRefusal("r", "o", "f", ""), authz.ReasonSharedNotRoot},
		"pause":                    {refused(refusalPause, "ORKFLOW_NOT_FOUND", errRedaction), "ORKFLOW_NOT_FOUND"},
		"uncertain named":          {poolPlanError(&engine.PoolResourcesUnsatisfiableError{Pool: "main", Task: "t", Largest: nil}), "RESOURCES_UNSATISFIABLE"},
		"unclassified unavailable": {connect.NewError(connect.CodeUnavailable, errRedaction), "OUTAGE"},
		"unclassified internal":    {connect.NewError(connect.CodeInternal, errRedaction), "INTERNAL"},
		"profile unavailable":      {poolPlanError(&engine.ProfileUnavailableError{Pool: "main", Profile: "gpu", Detail: errRedaction.Error(), Nowhere: true}), "PROFILE_UNAVAILABLE"},
	} {
		t.Run(name, func(t *testing.T) {
			got := refusalSentence(tc.err)
			if got == "" || !strings.Contains(got, tc.names) {
				t.Fatalf("refusalSentence = %q, want it to name %q", got, tc.names)
			}
			for _, leak := range redactionLeaks {
				if strings.Contains(got, leak) {
					t.Fatalf("refusalSentence names %q: %q", leak, got)
				}
			}
		})
	}
	t.Run("every refusal type", func(t *testing.T) {
		for _, rule := range refusalTypes {
			cause, ok := refusalOfRule(rule.name)
			if !ok {
				t.Fatalf("no representative error for %q", rule.name)
			}
			got := refusalSentence(cause)
			if got == "" {
				t.Fatalf("%s has no sentence", rule.name)
			}
			for _, leak := range redactionLeaks {
				if strings.Contains(got, leak) {
					t.Fatalf("%s names %q: %q", rule.name, leak, got)
				}
			}
		}
	})
}

func serviceerrorPermissionDeniedForTest() error {
	return serviceerror.NewPermissionDenied("no", "")
}

// failingRetentionAdmin answers one namespace retention, or fails its read.
type failingRetentionAdmin struct {
	retention time.Duration
	err       error
}

func (a *failingRetentionAdmin) NamespaceRetention(context.Context, string) (time.Duration, error) {
	if a.err != nil {
		return 0, a.err
	}
	return a.retention, nil
}
func (a *failingRetentionAdmin) SetNamespaceRetention(_ context.Context, _ string, d time.Duration) (time.Duration, error) {
	a.retention = d
	return d, nil
}

func newTestRetention(admin *failingRetentionAdmin) *archive.RetentionController {
	return archive.NewRetentionController(nil, admin, "ork-main", time.Hour, nil)
}

// TestCheckClaimAge_AReadFailureNamesNoNewKey: a retention or claim-age read
// that fails is redacted Unavailable with the same-key guidance and never
// names a new key or the store's or cluster's address.
func TestCheckClaimAge_AReadFailureNamesNoNewKey(t *testing.T) {
	for _, stage := range []string{"claim_life", "retention"} {
		t.Run(stage, func(t *testing.T) {
			admin := &failingRetentionAdmin{retention: time.Hour}
			if stage == "retention" {
				admin.err = errRedaction
			}
			claimer := &fixedLifeClaimer{at: time.Now(), lifeErr: errRedaction}
			if stage == "retention" {
				claimer.lifeErr = nil
			}
			s := quietService(Config{Idempotency: claimer,
				Retention: newTestRetention(admin)})
			err := s.checkClaimAge(context.Background(), &artifacts.ClaimSlot{ClaimWorkflowID: "wf", ClaimExecution: "exec-1", RunID: "ork-1"})
			if err == nil {
				t.Fatal("checkClaimAge succeeded with an unreadable claim or retention")
			}
			answer := s.claimAgeRefusal(context.Background(), "k", err)
			text := answer.Error()
			for _, leak := range redactionLeaks {
				if strings.Contains(text, leak) {
					t.Fatalf("answer names %q: %q", leak, text)
				}
			}
			if strings.Contains(text, "new key") {
				t.Fatalf("a read failure named a new key: %q", text)
			}
			if !strings.Contains(text, "submit again under the same key") {
				t.Fatalf("answer %q lacks the same-key guidance", text)
			}
		})
	}
}

// TestAccess_AnOrkflowScopedRetryOfAGoneSourceIsRefused: the source-run check
// needs run.read on a source_run_id, so a caller bound only at one Orkflow
// scope is refused once that source has left the archive — refused by the
// interceptor in enforce mode, and by the source check itself in observe, so
// neither mode answers the retry.
func TestAccess_AnOrkflowScopedRetryOfAGoneSourceIsRefused(t *testing.T) {
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "ork-gone", IdempotencyKey: "k"}
	for _, mode := range []string{authn.ModeObserve, authn.ModeEnforce} {
		t.Run(mode, func(t *testing.T) {
			s := newAccessService(t)
			roles := []*orkstackv1.Role{{Name: "submits", Permissions: []string{string(authz.PermRunSubmit)}}}
			binding := &orkstackv1.Binding{Name: "scoped", Role: "submits",
				Scope: "orkflow:default/hello_ork", Subjects: []string{"user:corp:alice"}}
			s.access, _ = accessFor(t, mode, roles, binding)
			ctx := asAlice(mode)
			_, _, err := s.admitCall(ctx, orkstackv1connect.RunServiceSubmitRunProcedure, msg, "")
			if mode == authn.ModeEnforce {
				if connect.CodeOf(err) != connect.CodePermissionDenied {
					t.Fatalf("enforce admitCall = %v, want permission_denied", err)
				}
				return
			}
			if err != nil {
				return // a refusal is the required outcome
			}
			_, err = s.SubmitRun(ctx, connect.NewRequest(msg))
			if connect.CodeOf(err) != connect.CodeNotFound || !strings.Contains(err.Error(), `run "ork-gone"`) {
				t.Fatalf("observe retry of a gone source = %v, want NOT_FOUND naming the source", err)
			}
		})
	}
}

// TestPeekKeyed_NoKeyOrNoReaderHasNoAnswer: a keyless request and a keyed one
// with no readable binding are left to the ordinary path unchanged.
func TestPeekKeyed_NoKeyOrNoReaderHasNoAnswer(t *testing.T) {
	s := quietService(Config{Capabilities: testHeadCaps{}})
	origin := &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT}
	for _, msg := range []*orkstackv1.SubmitRunRequest{
		{OrkflowName: "hello_ork"},
		{OrkflowName: "hello_ork", IdempotencyKey: "k"},
	} {
		resp, answered, transient := s.peekKeyed(context.Background(), msg, origin)
		if resp != nil || answered || transient != nil {
			t.Fatalf("peekKeyed(%+v) = resp %v, answered %v, transient %v; want no answer", msg, resp, answered, transient)
		}
	}
}
