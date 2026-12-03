package image

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

// fakeRunner plays the Orker for the session's own logic: what it asks, in
// what order, and what it does with each kind of answer. It is no stand-in
// for a container: the Bash fixture, run by the real Orker code, is
// (TestIntegration_ProviderImage_*, providertest.Conformance).
type fakeRunner struct {
	iface     Interface
	answers   []fakeAnswer // one per Run, in order
	ops       []Operation
	trace     []string
	traceFail bool
	dead      bool
	unasked   bool
	// unaskedFor answers that many asks unconfirmed, then as usual.
	unaskedFor int
	aliveErr   error
	closed     bool
	secrets    []string
	onRun      func()
	policy     error
}

type fakeAnswer struct {
	exit   Exit
	result string
	files  map[string]string
	// unread is a runner that reports a normal end without reading.
	unread bool
}

func (r *fakeRunner) Interface(context.Context, *Provider) (Interface, error) { return r.iface, nil }
func (r *fakeRunner) OpenState(context.Context, *Provider, provider.Attempt) (State, error) {
	return fakeState{r}, nil
}
func (r *fakeRunner) Run(_ context.Context, op Operation, read func(Answer) error) (Exit, error) {
	r.ops = append(r.ops, op)
	if r.onRun != nil {
		r.onRun()
	}
	if len(r.answers) == 0 {
		return Exit{}, errors.New("no answer scripted")
	}
	a := r.answers[0]
	r.answers = r.answers[1:]
	if a.exit.Reason != "" || a.unread {
		return a.exit, nil
	}
	if err := read(fakeDir(a)); err != nil {
		return Exit{Reason: "SERVICE_EXITED", Detail: "exited 0 without an answer"}, nil
	}
	return Exit{}, nil
}
func (r *fakeRunner) log() AttemptLog {
	return AttemptLog{Trace: r.Trace, Mask: r.Mask, IsSecret: r.IsSecret,
		CheckImage: func(context.Context, string) error { return r.policy }}
}

func (r *fakeRunner) Trace(_ context.Context, line string) error {
	if r.traceFail {
		return errors.New("store down")
	}
	r.trace = append(r.trace, line)
	return nil
}
func (r *fakeRunner) Mask(text string) string {
	for _, s := range r.secrets {
		text = strings.ReplaceAll(text, s, "***")
	}
	return text
}
func (r *fakeRunner) IsSecret(text string) bool {
	for _, s := range r.secrets {
		if text == s {
			return true
		}
	}
	return false
}

type fakeState struct{ r *fakeRunner }

func (s fakeState) Volume() string { return "ork-state-test" }
func (s fakeState) Alive(context.Context) error {
	if s.r.dead {
		return fmt.Errorf("holder gone: %w", ErrStateLost)
	}
	if s.r.unasked {
		return fmt.Errorf("the runtime did not answer: %w", ErrStateUnconfirmed)
	}
	if s.r.unaskedFor > 0 {
		s.r.unaskedFor--
		return fmt.Errorf("the runtime did not answer: %w", ErrStateUnconfirmed)
	}
	return s.r.aliveErr
}
func (s fakeState) Close(context.Context) error { s.r.closed = true; return nil }

type fakeDir fakeAnswer

func (d fakeDir) Read(name string, limit int64) ([]byte, error) {
	var body string
	var ok bool
	if name == "result.json" {
		body, ok = d.result, d.result != ""
	} else {
		body, ok = d.files[name]
	}
	if !ok {
		return nil, fmt.Errorf("%s: %w", name, ErrNoFile)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%s: over %d bytes", name, limit)
	}
	return []byte(body), nil
}

func credentialAnswer(lifetime int, handle string) fakeAnswer {
	return fakeAnswer{result: fmt.Sprintf(`{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":%d,"handle":%q,"files":[{"name":"password","secret":true},{"name":"user","plain":true}]}`, lifetime, handle),
		files: map[string]string{"file-01": "s3cret-pass", "file-02": "app"}}
}

func noAnswer() fakeAnswer {
	return fakeAnswer{exit: Exit{Reason: "SERVICE_FAILED", Detail: "exited 1"}}
}

func newSession(t *testing.T, r *fakeRunner, maxLifetime time.Duration) provider.Session {
	t.Helper()
	p := &Provider{name: "gcp", audience: "aud", image: "r/i@sha256:" + strings.Repeat("a", 64), network: NetworkNone, maxLifetime: maxLifetime}
	if err := p.Bind(r, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	s, err := p.Login(WithAttempt(context.Background(), r.log()), "payments-app", provider.Attempt{Namespace: "payments", RunID: "ork-1", TaskID: "upload", Attempt: 2},
		func(context.Context) (string, time.Duration, error) {
			return "token-" + fmt.Sprint(len(r.ops)+1), time.Hour, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var dbRef = provider.Parsed{Ref: provider.Ref{Kind: provider.KindCredential, Locator: "database/creds/rw", Name: "db"}}

// TestSession_ACredentialIsTracedBeforeAndAfter: the line asking for a
// credential is stored before its container runs, the line naming what was
// issued after it answered; the bundle is the answer's files with their
// marks, and each operation carries a fresh token, the grant and its count.
func TestSession_ACredentialIsTracedBeforeAndAfter(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true}, answers: []fakeAnswer{credentialAnswer(3600, "lease/abc")}}
	s := newSession(t, r, time.Hour)
	b, err := s.Credential(context.Background(), dbRef)
	if err != nil {
		t.Fatal(err)
	}
	if string(b.Files["password"]) != "s3cret-pass" || !b.Plain["user"] || len(b.Secrets) != 1 || b.Lifetime != time.Hour {
		t.Fatalf("bundle %+v", b)
	}
	if len(r.trace) != 2 || !strings.HasPrefix(r.trace[0], `[ork] asking provider "gcp" for credential "db" (operation 1)`) ||
		!strings.Contains(r.trace[1], `credential "db" issued by provider "gcp", handle "lease/abc", expires `) {
		t.Fatalf("trace %q", r.trace)
	}
	op := r.ops[0]
	var req map[string]any
	if err := json.Unmarshal(op.Request, &req); err != nil || req["op"] != "credential" || req["locator"] != "database/creds/rw" || req["seq"] != 1.0 {
		t.Fatalf("request %s: %v", op.Request, err)
	}
	if string(op.Token) != "token-1" || !strings.Contains(string(op.Grant), "payments-app") || op.Context.Operation != 1 || op.Context.Attempt != 2 || op.State != "ork-state-test" {
		t.Fatalf("operation %+v", op)
	}
}

// TestSession_NoAnswerIsRepeatedOnlyForAnIdempotentImage: a credential
// operation that ended with no answer may have issued, so it is tried
// again only when the image says a repeat is safe, at most twice, each
// naming the operation it repeats; every one that ended with no answer
// leaves its line.
func TestSession_NoAnswerIsRepeatedOnlyForAnIdempotentImage(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true}, answers: []fakeAnswer{noAnswer(), credentialAnswer(60, "")}}
	s := newSession(t, r, time.Hour)
	_, err := s.Credential(context.Background(), dbRef)
	var pe *provider.Error
	if !errors.As(err, &pe) || pe.Class != provider.Unavailable || pe.Code != "SERVICE_FAILED" || len(r.ops) != 1 {
		t.Fatalf("not idempotent: %v after %d runs; want one run, unavailable SERVICE_FAILED", err, len(r.ops))
	}
	if !strings.Contains(strings.Join(r.trace, "\n"), "gave no answer for credential \"db\" (operation 1)") {
		t.Fatalf("trace %q", r.trace)
	}

	r = &fakeRunner{iface: Interface{Credentials: true, Idempotent: true}, answers: []fakeAnswer{noAnswer(), noAnswer(), credentialAnswer(60, "")}}
	s = newSession(t, r, time.Hour)
	if _, err := s.Credential(context.Background(), dbRef); err != nil {
		t.Fatalf("idempotent: %v", err)
	}
	if len(r.ops) != 3 || r.ops[1].Context.RetryOf != 1 || r.ops[2].Context.RetryOf != 2 || r.ops[2].Context.Operation != 3 {
		t.Fatalf("repeats %+v", r.ops)
	}

	r = &fakeRunner{iface: Interface{Credentials: true, Idempotent: true}, answers: []fakeAnswer{noAnswer(), noAnswer(), noAnswer(), credentialAnswer(60, "")}}
	s = newSession(t, r, time.Hour)
	if _, err := s.Credential(context.Background(), dbRef); err == nil || len(r.ops) != 3 {
		t.Fatalf("a third repeat: %v after %d runs; want at most two repeats", err, len(r.ops))
	}
}

// TestSession_WhatAnAnswerCanMean: a violation reaches the engine as its
// contract error; a refusal's code goes through the masker; a handle that
// is one of the attempt's secrets is a violation; a lifetime over the
// declaration is refused; an answer whose trace cannot be stored is not
// used; a dead holder is the state lost.
func TestSession_WhatAnAnswerCanMean(t *testing.T) {
	cases := map[string]struct {
		runner func(*fakeRunner)
		check  func(*testing.T, error)
	}{
		"a violation": {func(r *fakeRunner) {
			r.answers = []fakeAnswer{{result: `{"schemaVersion":1,"seq":2,"ok":true}`}}
		}, func(t *testing.T, err error) {
			if !errors.Is(err, provider.ErrContractViolation) || !strings.Contains(err.Error(), CodeViolation) {
				t.Fatalf("%v; want the contract violation", err)
			}
		}},
		"a listed file missing": {func(r *fakeRunner) {
			a := credentialAnswer(60, "")
			delete(a.files, "file-02")
			r.answers = []fakeAnswer{a}
		}, func(t *testing.T, err error) {
			if !errors.Is(err, provider.ErrContractViolation) {
				t.Fatalf("%v; want the contract violation", err)
			}
		}},
		"a refusal quoting a secret": {func(r *fakeRunner) {
			r.secrets = []string{"TOPSECRET"}
			r.answers = []fakeAnswer{{result: `{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"refused","code":"TOPSECRET"}}`}}
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Class != provider.Refused || strings.Contains(err.Error(), "TOPSECRET") {
				t.Fatalf("%v; want refused, the code masked", err)
			}
		}},
		"a handle that is a secret": {func(r *fakeRunner) {
			r.secrets = []string{"lease-secret"}
			r.answers = []fakeAnswer{credentialAnswer(60, "lease-secret")}
		}, func(t *testing.T, err error) {
			if !errors.Is(err, provider.ErrContractViolation) {
				t.Fatalf("%v; want the contract violation", err)
			}
		}},
		"over max_lifetime": {func(r *fakeRunner) {
			r.answers = []fakeAnswer{credentialAnswer(7200, "lease/9")}
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Class != provider.Refused || pe.Code != "LIFETIME_OVER_MAX" || !errors.Is(err, provider.ErrUnusableAnswer) {
				t.Fatalf("%v; want refused LIFETIME_OVER_MAX, unusable", err)
			}
		}},
		"a normal end with no answer read": {func(r *fakeRunner) {
			r.answers = []fakeAnswer{{unread: true}}
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Code != "SERVICE_EXITED" {
				t.Fatalf("%v; want SERVICE_EXITED, never an empty bundle", err)
			}
		}},
		"a handle holding the password it issues": {func(r *fakeRunner) {
			r.answers = []fakeAnswer{credentialAnswer(60, "lease:s3cret-pass")}
		}, func(t *testing.T, err error) {
			if !errors.Is(err, provider.ErrContractViolation) {
				t.Fatalf("%v; want the contract violation", err)
			}
		}},
		"an oversize result.json": {func(r *fakeRunner) {
			r.answers = []fakeAnswer{{result: `{"schemaVersion":1,"seq":1,"ok":true}` + strings.Repeat(" ", MaxResultBytes)}}
		}, func(t *testing.T, err error) {
			if !errors.Is(err, provider.ErrContractViolation) {
				t.Fatalf("%v; want the contract violation, not no answer", err)
			}
		}},
		"a trace that cannot be stored": {func(r *fakeRunner) {
			r.traceFail = true
			r.answers = []fakeAnswer{credentialAnswer(60, "")}
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Code != "TRACE_UNSTORED" {
				t.Fatalf("%v; want TRACE_UNSTORED", err)
			}
		}},
		"a holder the runtime could not be asked about": {func(r *fakeRunner) {
			r.unasked = true
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Code != "STATE_UNCONFIRMED" || pe.Class != provider.Unavailable {
				t.Fatalf("%v; want STATE_UNCONFIRMED, unavailable", err)
			}
		}},
		"a dead holder": {func(r *fakeRunner) {
			r.dead = true
		}, func(t *testing.T, err error) {
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Code != "STATE_LOST" {
				t.Fatalf("%v; want STATE_LOST", err)
			}
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := &fakeRunner{iface: Interface{Credentials: true}}
			c.runner(r)
			s := newSession(t, r, time.Hour)
			_, err := s.Credential(context.Background(), dbRef)
			c.check(t, err)
			if name == "a trace that cannot be stored" && len(r.ops) != 0 {
				t.Fatal("a container ran though its first line could not be stored")
			}
			if name == "over max_lifetime" && !strings.Contains(strings.Join(r.trace, "\n"), `handle "lease/9", which is not put in place: LIFETIME_OVER_MAX`) {
				t.Fatalf("a rejected issue left no line naming its handle: %q", r.trace)
			}
			if name == "a handle holding the password it issues" && (strings.Contains(strings.Join(r.trace, "\n"), "s3cret-pass") || strings.Contains(strings.Join(r.trace, "\n"), "issued by")) {
				t.Fatalf("a handle holding the issued password reached the trace: %q", r.trace)
			}
		})
	}
}

// TestSession_WhatTheInterfaceSays: an operation the image does not
// declare is not asked; renew is asked only of an image that answers it,
// and a reissue asks for a new credential; close is asked only of one that
// wants it, and the state mount is discarded either way.
func TestSession_WhatTheInterfaceSays(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true}}
	s := newSession(t, r, time.Hour)
	if _, err := s.Secret(context.Background(), provider.Parsed{Ref: provider.Ref{Kind: provider.KindSecret, Locator: "a"}}); err == nil || len(r.ops) != 0 {
		t.Fatalf("a secret of an image that answers none: %v", err)
	}
	if _, err := s.Renew(context.Background(), provider.Bundle{Handle: handle{ref: dbRef.Ref}}); !errors.Is(err, provider.ErrReissue) {
		t.Fatalf("renew of an image that does not renew: %v", err)
	}
	if err := s.Close(context.Background()); err != nil || len(r.ops) != 0 || !r.closed {
		t.Fatalf("close of an image that wants none: %v, ops %d, state closed %v", err, len(r.ops), r.closed)
	}

	r = &fakeRunner{iface: Interface{Credentials: true, Renew: true, Close: true},
		answers: []fakeAnswer{{result: `{"schemaVersion":1,"seq":1,"ok":true,"reissue":true}`}, {result: `{"schemaVersion":1,"seq":1,"ok":true}`}}}
	s = newSession(t, r, time.Hour)
	if _, err := s.Renew(context.Background(), provider.Bundle{Handle: handle{ref: dbRef.Ref}}); !errors.Is(err, provider.ErrReissue) {
		t.Fatalf("a renew answered reissue: %v", err)
	}
	if err := s.Close(context.Background()); err != nil || !r.closed || !strings.Contains(r.trace[len(r.trace)-1], `provider "gcp" closed`) {
		t.Fatalf("close: %v, trace %q", err, r.trace)
	}

	r = &fakeRunner{iface: Interface{Credentials: true, Params: []string{"ttl"}}}
	s = newSession(t, r, time.Hour)
	ref := dbRef
	ref.Ref.Params = map[string]string{"scope": "x"}
	if _, err := s.Credential(context.Background(), ref); err == nil || len(r.ops) != 0 {
		t.Fatalf("a param the interface does not declare: %v", err)
	}
}

// TestSession_OnlyWhatASecondContainerCouldChangeIsRepeated: an image
// that runs as root would run as root again, so even an idempotent one is
// not asked again after it.
func TestSession_OnlyWhatASecondContainerCouldChangeIsRepeated(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true, Idempotent: true},
		answers: []fakeAnswer{{exit: Exit{Reason: "SERVICE_RUNS_AS_ROOT", Detail: "root"}}, credentialAnswer(60, "")}}
	s := newSession(t, r, time.Hour)
	if _, err := s.Credential(context.Background(), dbRef); err == nil || len(r.ops) != 1 {
		t.Fatalf("%v after %d runs; want one run", err, len(r.ops))
	}
}

// TestSession_NoAnswerIsTracedAfterItsDeadline: the line saying an
// operation may have issued is stored even when the operation's own
// context has ended, which is when it matters.
func TestSession_NoAnswerIsTracedAfterItsDeadline(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true}, answers: []fakeAnswer{{exit: Exit{Reason: "SERVICE_UNRESPONSIVE", Detail: "hung"}}}}
	s := newSession(t, r, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	r.onRun = cancel
	if _, err := s.Credential(ctx, dbRef); err == nil {
		t.Fatal("a hung operation answered")
	}
	if !strings.Contains(strings.Join(r.trace, "\n"), "gave no answer") {
		t.Fatalf("trace %q", r.trace)
	}
}

// TestSession_CloseIsOnceAndAfterOperations: a closed session runs no
// more operations, and a second Close does nothing.
func TestSession_CloseIsOnceAndAfterOperations(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true, Close: true}, answers: []fakeAnswer{{result: `{"schemaVersion":1,"seq":1,"ok":true}`}}}
	s := newSession(t, r, time.Hour)
	if err := s.Close(context.Background()); err != nil || len(r.ops) != 1 {
		t.Fatalf("close: %v, %d runs", err, len(r.ops))
	}
	if err := s.Close(context.Background()); err != nil || len(r.ops) != 1 {
		t.Fatalf("a second close: %v, %d runs", err, len(r.ops))
	}
	var pe *provider.Error
	if _, err := s.Credential(context.Background(), dbRef); !errors.As(err, &pe) || pe.Code != "SESSION_CLOSED" || len(r.ops) != 1 {
		t.Fatalf("an operation after close: %v", err)
	}
}

// TestSession_ACloseAnsweredAsASecretIsAViolation: a close the image
// answers with a secret's shape (one file, named value) breaks its contract,
// and the session still discards its state. An integration run found this
// shape by accident, in a fixture that answered every operation alike.
func TestSession_ACloseAnsweredAsASecretIsAViolation(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true, Close: true}, answers: []fakeAnswer{
		{result: `{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}`, files: map[string]string{"file-01": "x"}}}}
	s := newSession(t, r, time.Hour)
	err := s.Close(context.Background())
	var pe *provider.Error
	if !errors.Is(err, provider.ErrContractViolation) || !errors.As(err, &pe) || pe.Code != CodeViolation || !r.closed {
		t.Fatalf("Close = %v, state closed %v; want SERVICE_CONTRACT_VIOLATION and the state discarded", err, r.closed)
	}
	if !strings.Contains(strings.Join(r.trace, "\n"), `provider "gcp" close failed`) {
		t.Fatalf("trace %q", r.trace)
	}
}

// TestSession_TheRunsPolicyIsJudgedAtLoginAndAtEachOperation: an image the
// run's pinned policy refuses is refused before it is pulled, at login, and
// again at an operation should the policy refuse it later; neither is
// retried (IMAGE_NOT_PERMITTED, a contract violation).
func TestSession_TheRunsPolicyIsJudgedAtLoginAndAtEachOperation(t *testing.T) {
	refused := func(t *testing.T, err error) {
		t.Helper()
		var pe *provider.Error
		if !errors.Is(err, provider.ErrContractViolation) || !errors.As(err, &pe) || pe.Code != "IMAGE_NOT_PERMITTED" {
			t.Fatalf("%v; want IMAGE_NOT_PERMITTED, not retried", err)
		}
	}
	r := &fakeRunner{iface: Interface{Credentials: true}, policy: errors.New("registry r is not allowed")}
	p := &Provider{name: "gcp", audience: "aud", image: "r/i@sha256:" + strings.Repeat("a", 64), network: NetworkNone, maxLifetime: time.Hour}
	if err := p.Bind(r, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	_, err := p.Login(WithAttempt(context.Background(), r.log()), "app", provider.Attempt{Attempt: 1},
		func(context.Context) (string, time.Duration, error) { return "t", time.Hour, nil })
	refused(t, err)

	r = &fakeRunner{iface: Interface{Credentials: true}}
	s := newSession(t, r, time.Hour)
	r.policy = errors.New("registry r is not allowed")
	_, err = s.Credential(context.Background(), dbRef)
	refused(t, err)
	if len(r.ops) != 0 {
		t.Fatal("a container ran for an image the run's policy refuses")
	}
}

func TestProvider_BindAndLogin(t *testing.T) {
	p := &Provider{name: "gcp", timeout: time.Minute}
	if err := p.Bind(&fakeRunner{}, 10*time.Second); err == nil {
		t.Fatal("a timeout over four call timeouts bound")
	}
	p = &Provider{name: "gcp"}
	if _, err := p.Login(context.Background(), "x", provider.Attempt{}, nil); err == nil {
		t.Fatal("a provider with no runner logged in")
	}
	if err := p.Bind(&fakeRunner{}, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	var pe *provider.Error
	if _, err := p.Login(context.Background(), "x", provider.Attempt{}, nil); !errors.As(err, &pe) || pe.Code != "NO_ATTEMPT_LOG" {
		t.Fatalf("a login with no attempt log: %v", err)
	}
	p = &Provider{name: "gcp"}
	if err := p.Bind(&fakeRunner{}, 0); err == nil {
		t.Fatal("bound with no call timeout")
	}
	if err := p.Bind(&fakeRunner{}, 10*time.Second); err != nil || p.timeout != 10*time.Second {
		t.Fatalf("bind: %v, timeout %s", err, p.timeout)
	}
	if got := p.CallTimeout(); got < 3*p.timeout {
		t.Fatalf("the engine's bound %s does not cover an operation and its two repeats", got)
	}
	if fmt.Sprint(Operation{Token: Sensitive("tok")}) == "" || strings.Contains(fmt.Sprintf("%v %+v %#v", Sensitive("tok"), Operation{Token: Sensitive("tok")}, Sensitive("tok")), "tok") {
		t.Fatal("a token prints")
	}
}

// TestSession_ACloseWaitsOutAnUnconfirmedState: a close has no next
// operation, so an unconfirmed state is asked again until the runtime
// answers, and the close that revokes runs; any other operation fails
// STATE_UNCONFIRMED at once and keeps the state.
func TestSession_ACloseWaitsOutAnUnconfirmedState(t *testing.T) {
	defer func(w time.Duration) { aliveRetryWait = w }(aliveRetryWait)
	aliveRetryWait = 0
	r := &fakeRunner{iface: Interface{Credentials: true, Close: true}, answers: []fakeAnswer{{result: `{"schemaVersion":1,"seq":1,"ok":true}`}}}
	s := newSession(t, r, time.Hour)
	r.unaskedFor = 3
	if err := s.Close(context.Background()); err != nil || len(r.ops) != 1 || r.unaskedFor != 0 {
		t.Fatalf("close: %v, %d runs, %d asks left", err, len(r.ops), r.unaskedFor)
	}

	r = &fakeRunner{iface: Interface{Credentials: true}}
	s = newSession(t, r, time.Hour)
	r.unaskedFor = 1
	var pe *provider.Error
	if _, err := s.Credential(context.Background(), dbRef); !errors.As(err, &pe) || pe.Code != "STATE_UNCONFIRMED" || len(r.ops) != 0 || r.closed {
		t.Fatalf("a credential on an unconfirmed state: %v, %d runs, closed %t", err, len(r.ops), r.closed)
	}
}

// TestSession_ACanceledAskIsACancel: an ask that ended because the attempt
// did is a cancel, never a fault of the runtime's or a lost state.
func TestSession_ACanceledAskIsACancel(t *testing.T) {
	r := &fakeRunner{iface: Interface{Credentials: true}}
	s := newSession(t, r, time.Hour)
	r.aliveErr = fmt.Errorf("state volume v: %w", context.Canceled)
	var pe *provider.Error
	if _, err := s.Credential(context.Background(), dbRef); !errors.As(err, &pe) || pe.Code != "OPERATION_CANCELED" || !errors.Is(err, context.Canceled) {
		t.Fatalf("%v; want OPERATION_CANCELED", err)
	}
}
