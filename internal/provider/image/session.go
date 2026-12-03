package image

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
)

// Interface is what an image's packed interface says it answers
// (provider-contract.md §3), read by digest, once.
type Interface struct {
	Secrets, Credentials, Ciphertext, Renew, Close, Idempotent bool
	Params                                                     []string
}

// Runner is how an Orker runs a provider image's operations. Each call is
// bounded by its ctx. Every error it returns is an *provider.Error: an image
// whose labels the Orker cannot host is a contract violation
// (SERVICE_CONTRACT_UNSUPPORTED, SERVICE_PROFILE_UNSUPPORTED as its code);
// a step of its own that could not be made is unavailable, its code naming
// the step.
type Runner interface {
	// Interface reads the image's labels by digest and answers what it
	// declares.
	Interface(ctx context.Context, p *Provider) (Interface, error)
	// OpenState makes a session's state mount (D1).
	OpenState(ctx context.Context, p *Provider, who provider.Attempt) (State, error)
	// Run runs one operation's container to its end, then calls read once
	// with its answer directory, and never after it returns. It returns how
	// the container ended, by servicehost.Meaning's per-operation column. An
	// error means the container never started (its answer holder, volume or
	// container could not be made, started or opened: D1a); a container
	// that started and failed is an Exit.
	Run(ctx context.Context, op Operation, read func(Answer) error) (Exit, error)
}

// AttemptLog is the one attempt's own log and masker. A provider is shared
// by every attempt of its Orker, so the attempt's are carried in the
// context the Orker hands its provider engine (WithAttempt), and a session
// keeps those of the attempt that opened it.
type AttemptLog struct {
	// Trace writes one [ork] line to the attempt's own log, masked, and
	// returns once it is stored (provider-contract.md §5.3).
	Trace func(ctx context.Context, line string) error
	// Mask is the attempt's masker over text an image wrote.
	Mask func(text string) string
	// IsSecret reports whether text is, or holds, one of the attempt's own
	// secret values, which a handle must never be.
	IsSecret func(text string) bool
	// CheckImage judges the provider's image against the policy the run
	// pinned at submit, at every operation (provider-contract.md D4); nil
	// for a run that pinned none.
	CheckImage func(ctx context.Context, image string) error
}

type attemptKey struct{}

// WithAttempt carries an attempt's log and masker to the sessions its
// engine opens.
func WithAttempt(ctx context.Context, log AttemptLog) context.Context {
	return context.WithValue(ctx, attemptKey{}, log)
}

func attemptFrom(ctx context.Context) (AttemptLog, bool) {
	log, ok := ctx.Value(attemptKey{}).(AttemptLog)
	return log, ok && log.Trace != nil && log.Mask != nil && log.IsSecret != nil
}

// State is a session's state mount.
type State interface {
	Volume() string
	Alive(ctx context.Context) error
	Close(ctx context.Context) error
}

// Answer is an operation's answer directory, read as 14 §4.3 says: one
// handle, no link followed, each file copied once.
type Answer interface {
	// Read reads one file of the lane, at most limit bytes. A file that is
	// not there wraps ErrNoFile; one that is over limit, not a regular file
	// or a link is any other error, a violation.
	Read(name string, limit int64) ([]byte, error)
}

// ErrNoFile is a file the answer directory does not hold.
var ErrNoFile = errors.New("no such file in the answer")

// ErrStateLost is a session whose state mount is gone, holder or volume, and
// what the session kept with it: no operation of the session can run, and
// the operation fails STATE_LOST rather than be handed an empty mount.
var ErrStateLost = errors.New("the login's state is gone")

// ErrStateUnconfirmed is a state mount the runtime could not be asked about:
// it says nothing of the state, which the session keeps; the operation fails
// STATE_UNCONFIRMED, unavailable, and the next one asks again.
var ErrStateUnconfirmed = errors.New("the runtime could not say whether the login's state is still held")

// Exit is how an operation's container ended: Reason is "" for its normal
// end, or one of the family's reasons (SERVICE_EXITED, SERVICE_FAILED,
// SERVICE_UNRESPONSIVE, SERVICE_OOM_KILLED, CONTAINER_STOPPED_BY_RUNTIME,
// SERVICE_RUNS_AS_ROOT); Detail is the Orker's own sentence.
type Exit struct {
	Reason string
	Detail string
}

// repeatable are the endings an idempotent image's operation may be tried
// again after: what a second container could end otherwise. An image that
// runs as root would run as root again.
var repeatable = map[string]bool{"SERVICE_EXITED": true, "SERVICE_FAILED": true, "SERVICE_UNRESPONSIVE": true,
	"SERVICE_OOM_KILLED": true, "CONTAINER_STOPPED_BY_RUNTIME": true}

// Sensitive is material of one exchange (a token, a ciphertext): it is
// written into the lane and never printed.
type Sensitive []byte

func (Sensitive) String() string   { return "[sensitive]" }
func (Sensitive) GoString() string { return "[sensitive]" }

// Operation is one operation's container, as plain values: the Orker
// builds its service.json with servicehost from Context.
type Operation struct {
	Provider *Provider
	State    string
	Context  ContextValues
	// The lane's first step: request.json is its marker and is written
	// last; Token and Ciphertext are sensitive steps.
	Token, Ciphertext Sensitive
	Grant, Request    []byte
	// Mask is the attempt's masker, for what the Orker logs of a helper's
	// output (D6).
	Mask func(string) string
}

// ContextValues are what the provider profile puts in service.json.
type ContextValues struct {
	Namespace string
	RunID     string
	Task      string
	Item      *int
	Attempt   int
	Operation int
	RetryOf   int
	Limits    ContextLimits
}

// ContextLimits are the profile's limits block (provider-contract.md §5.1).
type ContextLimits struct {
	StopSeconds        int   `json:"stopSeconds"`
	OperationSeconds   int   `json:"operationSeconds"`
	MaxFiles           int   `json:"maxFiles"`
	MaxFileBytes       int64 `json:"maxFileBytes"`
	MaxResultBytes     int   `json:"maxResultBytes"`
	MaxStateBytes      int64 `json:"maxStateBytes"`
	MaxLifetimeSeconds int64 `json:"maxLifetimeSeconds"`
}

// Bind gives the provider the Orker's runner and the bound of one
// operation (the Orker's call timeout, when the declaration sets none). It
// is called once, before any login; ork binds nothing.
func (p *Provider) Bind(r Runner, callTimeout time.Duration) error {
	if callTimeout <= 0 {
		return fmt.Errorf("provider %s: a call timeout of %s", p.name, callTimeout)
	}
	if p.timeout == 0 {
		p.timeout = callTimeout
	}
	if p.timeout > 4*callTimeout {
		return fmt.Errorf("provider %s: timeout %s is over four call timeouts (%s)", p.name, p.timeout, 4*callTimeout)
	}
	p.runner = r
	return nil
}

// maxRetries is how often an idempotent image's operation that ended with
// no answer is tried again (provider-contract.md §6).
const maxRetries = 2

// operationSlack is what one operation's container may take beyond its own
// bound: the stop sequence, and the Orker's steps around it.
const operationSlack = StopSeconds*time.Second + 2*time.Minute

// CallTimeout is the engine's bound of one call to this provider: an
// operation and the repeats an idempotent image may have (provider.CallBounder).
func (p *Provider) CallTimeout() time.Duration {
	return (maxRetries + 1) * (p.timeout + operationSlack)
}

// traceTimeout bounds a trace line written after its operation's own
// context ended: the line says what may have been issued, so it is written
// even then.
const traceTimeout = 10 * time.Second

// Login opens a session: one per (attempt, provider, grant or none). It
// checks the image's interface and makes the session's state mount; no
// container runs until an operation is asked.
func (p *Provider) Login(ctx context.Context, principal string, who provider.Attempt, token provider.TokenSource) (provider.Session, error) {
	if p.runner == nil {
		return nil, &provider.Error{Class: provider.Unavailable, Op: "login", Code: "NOT_HOSTED",
			Err: errors.New("this process runs no provider image")}
	}
	log, ok := attemptFrom(ctx)
	if !ok {
		return nil, &provider.Error{Class: provider.Unavailable, Op: "login", Code: "NO_ATTEMPT_LOG",
			Err: errors.New("the attempt's log was not handed to its provider engine")}
	}
	grant, err := json.Marshal(map[string]string{"principal": principal})
	if err != nil {
		return nil, err
	}
	if log.CheckImage != nil {
		// Judged before the image is pulled, as at every operation after.
		if err := log.CheckImage(ctx, p.image); err != nil {
			return nil, &provider.Error{Class: provider.Unavailable, Op: "login", Code: "IMAGE_NOT_PERMITTED",
				Err: fmt.Errorf("%w: %v", provider.ErrContractViolation, err)}
		}
	}
	iface, err := p.runner.Interface(ctx, p)
	if err != nil {
		return nil, asProviderError("login", "INTERFACE_UNREAD", err)
	}
	state, err := p.runner.OpenState(ctx, p, who)
	if err != nil {
		return nil, asProviderError("login", "STATE_UNAVAILABLE", err)
	}
	return &session{p: p, iface: iface, state: state, who: who, token: token, grant: grant, log: log}, nil
}

// asProviderError keeps a runner's *provider.Error, and gives anything else
// the class unavailable and code.
func asProviderError(op, code string, err error) error {
	var pe *provider.Error
	if errors.As(err, &pe) {
		return err
	}
	return &provider.Error{Class: provider.Unavailable, Op: op, Code: code, Err: err}
}

// session is one attempt's session with one provider image.
type session struct {
	p     *Provider
	iface Interface
	state State
	who   provider.Attempt
	token provider.TokenSource
	grant []byte
	log   AttemptLog

	// mu holds one operation at a time, so the state mount is never in two
	// containers, and orders Close after any operation running.
	mu     sync.Mutex
	n      int
	closed bool
}

// handle is what Renew needs of a bundle: the credential it was issued for.
type handle struct {
	ref provider.Ref
}

func (s *session) Lifetime() time.Duration { return 0 }

func (s *session) Secret(ctx context.Context, ref provider.Parsed) (provider.Value, error) {
	if !s.iface.Secrets {
		return provider.Value{}, &provider.Error{Class: provider.Invalid, Op: "read", Code: "NO_SECRETS"}
	}
	if len(ref.Ref.Ciphertext) > 0 && !s.iface.Ciphertext {
		return provider.Value{}, &provider.Error{Class: provider.Invalid, Op: "read", Code: "NO_CIPHERTEXT"}
	}
	res, files, err := s.operate(ctx, OpSecret, ref.Ref)
	if err != nil {
		return provider.Value{}, err
	}
	value, ok := files["value"]
	if len(res.Files) != 1 || !ok {
		// ParseResult admits no other shape; this is its guard, not a path.
		return provider.Value{}, violationError(OpSecret, "a secret's answer is one file, named value")
	}
	return provider.Value{Bytes: value}, nil
}

func (s *session) Credential(ctx context.Context, ref provider.Parsed) (provider.Bundle, error) {
	if !s.iface.Credentials {
		return provider.Bundle{}, &provider.Error{Class: provider.Invalid, Op: "issue", Code: "NO_CREDENTIALS"}
	}
	if err := provider.ValidParams(ref.Ref.Params, s.iface.Params); err != nil {
		return provider.Bundle{}, &provider.Error{Class: provider.Invalid, Op: "issue", Code: "PARAMS", Err: err}
	}
	res, files, err := s.operate(ctx, OpCredential, ref.Ref)
	if err != nil {
		return provider.Bundle{}, err
	}
	return bundle(res, files, ref.Ref), nil
}

func (s *session) Renew(ctx context.Context, b provider.Bundle) (provider.Bundle, error) {
	h, ok := b.Handle.(handle)
	if !s.iface.Renew || !ok {
		return provider.Bundle{}, provider.ErrReissue
	}
	res, files, err := s.operate(ctx, OpRenew, h.ref)
	if err != nil {
		return provider.Bundle{}, err
	}
	if res.Reissue {
		return provider.Bundle{}, provider.ErrReissue
	}
	return bundle(res, files, h.ref), nil
}

// Close asks the image to revoke what the session issued, where it wants
// that, and discards the state mount, after any operation running. A close
// that fails is logged and counted, never the task's: close is a courtesy
// and never the control. A second Close does nothing.
func (s *session) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	var closeErr error
	if s.iface.Close {
		// The close is asked even when the attempt's context has ended: it
		// is what revokes, under a bound of its own.
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.p.timeout+operationSlack)
		_, _, closeErr = s.operateLocked(closeCtx, OpClose, provider.Ref{})
		cancel()
		line := fmt.Sprintf("[ork] provider %q closed", s.p.name)
		if closeErr != nil {
			line = fmt.Sprintf("[ork] provider %q close failed", s.p.name)
			// What the session issued was not revoked: it lives at the
			// provider until its own lifetime ends.
			slog.Error("a provider image's close failed, so what its login issued was not revoked and lives until it expires",
				"provider", s.p.name, "error", closeErr)
		}
		closeErr = errors.Join(closeErr, s.traceAfter(ctx, line))
	}
	s.closed = true
	return errors.Join(closeErr, s.state.Close(context.WithoutCancel(ctx)))
}

func bundle(res Result, files map[string][]byte, ref provider.Ref) provider.Bundle {
	b := provider.Bundle{Files: files, Plain: map[string]bool{}, Lifetime: res.Lifetime, Handle: handle{ref: ref}}
	for _, f := range res.Files {
		if f.Plain {
			b.Plain[f.Name] = true
		}
		if f.Secret && len(b.Secrets) < provider.MaxBundleSecrets {
			b.Secrets = append(b.Secrets, files[f.Name])
		}
	}
	return b
}

// operate runs one operation, and an idempotent image's repeats of one
// that ended with no answer, at most maxRetries.
func (s *session) operate(ctx context.Context, op string, ref provider.Ref) (Result, map[string][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Result{}, nil, &provider.Error{Class: provider.Unavailable, Op: op, Code: "SESSION_CLOSED"}
	}
	return s.operateLocked(ctx, op, ref)
}

func (s *session) operateLocked(ctx context.Context, op string, ref provider.Ref) (Result, map[string][]byte, error) {
	issues := op == OpCredential || op == OpRenew
	retryOf := 0
	for try := 0; ; try++ {
		s.n++
		n := s.n
		res, files, repeat, err := s.once(ctx, op, ref, n, retryOf)
		if !repeat {
			return res, files, err
		}
		if issues {
			if terr := s.traceAfter(ctx, fmt.Sprintf("[ork] provider %q gave no answer for credential %q (operation %d): it may have issued one that is not recorded", s.p.name, ref.Name, n)); terr != nil {
				err = errors.Join(err, terr)
			}
		}
		// A secret issues nothing and is retried by the one retry rule; a
		// credential or a renew that ended with no answer may have issued,
		// so only an image that says a repeat is safe is asked again here.
		if !issues || !s.iface.Idempotent || try >= maxRetries || ctx.Err() != nil {
			return Result{}, nil, err
		}
		retryOf = n
	}
}

// alive asks whether the session's state is still held. A close has no
// next operation to wait for: it asks again, aliveRetryWait apart, for as
// long as its own bound lets it, since a close that is never asked leaves
// what the session issued live at the provider until it expires.
func (s *session) alive(ctx context.Context, op string) error {
	for {
		err := s.state.Alive(ctx)
		if err == nil || op != OpClose || !errors.Is(err, ErrStateUnconfirmed) {
			return err
		}
		t := time.NewTimer(aliveRetryWait)
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
	}
}

// aliveRetryWait is the pause between a close's asks of an unconfirmed state.
var aliveRetryWait = 2 * time.Second

// once runs one operation's container. repeat is an operation that ended
// with no answer in a way a second container might not.
func (s *session) once(ctx context.Context, op string, ref provider.Ref, n, retryOf int) (Result, map[string][]byte, bool, error) {
	fail := func(class provider.Class, code string, err error) error {
		return &provider.Error{Class: class, Op: op, Code: code, Err: err}
	}
	if s.log.CheckImage != nil {
		if err := s.log.CheckImage(ctx, s.p.image); err != nil {
			// The run's own policy refuses the operator's image: no attempt of
			// this run could differ.
			return Result{}, nil, false, &provider.Error{Class: provider.Unavailable, Op: op, Code: "IMAGE_NOT_PERMITTED",
				Err: fmt.Errorf("%w: %v", provider.ErrContractViolation, err)}
		}
	}
	if err := s.alive(ctx, op); err != nil {
		switch {
		case errors.Is(err, ErrStateLost):
			return Result{}, nil, false, fail(provider.Unavailable, "STATE_LOST", err)
		case errors.Is(err, ErrStateUnconfirmed):
			// Not known to be lost: the state is kept for the next operation.
			return Result{}, nil, false, fail(provider.Unavailable, "STATE_UNCONFIRMED", err)
		}
		return Result{}, nil, false, fail(provider.Unavailable, "OPERATION_CANCELED", err)
	}
	token, _, err := s.token(ctx)
	if err != nil {
		return Result{}, nil, false, asProviderError(op, "TOKEN_UNAVAILABLE", err)
	}
	request, err := json.Marshal(struct {
		SchemaVersion int               `json:"schemaVersion"`
		Seq           int               `json:"seq"`
		Op            string            `json:"op"`
		Name          string            `json:"name"`
		Locator       string            `json:"locator"`
		Field         string            `json:"field"`
		Params        map[string]string `json:"params"`
	}{1, 1, op, ref.Name, locatorOf(ref), fieldOf(ref), paramsOf(ref)})
	if err != nil {
		return Result{}, nil, false, err
	}
	issues := op == OpCredential || op == OpRenew
	if issues {
		// Written, and stored, before the container starts: an image that
		// issues and then hangs still leaves this line (§5.3).
		if err := s.log.Trace(ctx, fmt.Sprintf("[ork] asking provider %q for credential %q (operation %d)", s.p.name, ref.Name, n)); err != nil {
			return Result{}, nil, false, fail(provider.Unavailable, "TRACE_UNSTORED", err)
		}
	}
	operation := Operation{Provider: s.p, State: s.state.Volume(), Token: Sensitive(token), Grant: s.grant, Ciphertext: Sensitive(ref.Ciphertext), Request: request, Mask: s.log.Mask,
		Context: ContextValues{Namespace: s.who.Namespace, RunID: s.who.RunID, Task: s.who.TaskID, Attempt: s.who.Attempt, Operation: n, RetryOf: retryOf,
			Limits: s.p.limits()}}
	var (
		res       Result
		answered  bool
		violation error
		refusal   error
		files     = map[string][]byte{}
	)
	exit, err := s.p.runner.Run(ctx, operation, func(a Answer) error {
		raw, rerr := a.Read("result.json", MaxResultBytes)
		if errors.Is(rerr, ErrNoFile) {
			return rerr // no answer: the exit says what that means
		}
		answered = true
		if rerr != nil {
			violation = violationError(op, "result.json: %v", rerr)
			return nil
		}
		if res, violation = ParseResult(raw, op, Limits{MaxLifetime: s.p.maxLifetime}); violation != nil {
			if errors.Is(violation, provider.ErrUnusableAnswer) {
				refusal, violation = violation, nil
			}
			return nil
		}
		if res.Err != nil {
			return nil
		}
		for i, f := range res.Files {
			body, ferr := a.Read(LaneFile(i+1), MaxFileBytes)
			if ferr != nil {
				violation = violationError(op, "%s, listed as %q: %v", LaneFile(i+1), f.Name, ferr)
				return nil
			}
			files[f.Name] = body
		}
		return nil
	})
	if err != nil {
		return Result{}, nil, false, asProviderError(op, "RUN_FAILED", err)
	}
	if exit.Reason != "" || !answered {
		reason := exit.Reason
		if reason == "" {
			reason = "SERVICE_EXITED"
		}
		detail := s.log.Mask(exit.Detail)
		slog.Warn("a provider image's operation ended with no answer", "provider", s.p.name, "op", op, "operation", n, "reason", reason, "detail", detail)
		return Result{}, nil, repeatable[reason], fail(provider.Unavailable, reason, errors.New(detail))
	}
	shown := s.log.Mask(res.Handle)
	if violation == nil && res.Handle != "" {
		if violation = s.handleViolation(op, res, files); violation != nil {
			// It holds a secret the masker may not know yet.
			shown = "[withheld]"
		}
	}
	if violation != nil || refusal != nil {
		cause := violation
		if cause == nil {
			cause = refusal
		}
		var pe *provider.Error
		detail, code := cause, "unusable"
		if errors.As(cause, &pe) {
			code = pe.Code
			if pe.Err != nil {
				detail = pe.Err
			}
		}
		slog.Error("a provider image's answer cannot be used", "provider", s.p.name, "image", s.p.image, "op", op, "error", detail)
		if issues {
			// It may have issued what is now not put in place: the handle, if
			// it gave one, is what an operator revokes it by.
			if terr := s.traceAfter(ctx, fmt.Sprintf("[ork] provider %q answered for credential %q (operation %d) with handle %q, which is not put in place: %s",
				s.p.name, ref.Name, n, shown, code)); terr != nil {
				cause = errors.Join(cause, terr)
			}
		}
		return Result{}, nil, false, cause
	}
	if res.Err != nil {
		res.Err.Code = s.log.Mask(res.Err.Code)
		return Result{}, nil, false, res.Err
	}
	if issues {
		expires := "never"
		if res.Lifetime > 0 {
			expires = time.Now().Add(res.Lifetime).UTC().Format(time.RFC3339)
		}
		line := fmt.Sprintf("[ork] credential %q issued by provider %q, handle %q, expires %s", ref.Name, s.p.name, s.log.Mask(res.Handle), expires)
		if err := s.log.Trace(ctx, line); err != nil {
			// The credential was issued and will not be used: the Orker's own
			// log is then the only record an operator revokes it by.
			slog.Error("a provider image issued a credential whose record could not be stored; it is not used, revoke it by its handle",
				"provider", s.p.name, "credential", ref.Name, "handle", s.log.Mask(res.Handle), "expires", expires, "error", err)
			return Result{}, nil, false, fail(provider.Unavailable, "TRACE_UNSTORED", err)
		}
	}
	return res, files, false, nil
}

// handleViolation refuses a handle that is, or holds, a secret: one of the
// attempt's own, or a value of a file the same answer issues, which the
// masker does not know yet when the line naming the handle is stored.
func (s *session) handleViolation(op string, res Result, files map[string][]byte) error {
	if s.log.IsSecret(res.Handle) {
		// A value too short to mask is matched too, so a handle may break
		// this by holding a few common letters a secret happens to be.
		return violationError(op, "the handle is, or holds, one of the attempt's secret values (one too short to mask in logs is held to it too)")
	}
	for _, f := range res.Files {
		body := bytes.TrimSpace(files[f.Name])
		if !f.Plain && len(body) > 0 && strings.Contains(res.Handle, string(body)) {
			return violationError(op, "the handle holds the value of file %q", f.Name)
		}
	}
	return nil
}

// traceAfter writes a line that must be stored even once its operation's
// context has ended: what it says may be all an operator has.
func (s *session) traceAfter(ctx context.Context, line string) error {
	tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), traceTimeout)
	defer cancel()
	err := s.log.Trace(tctx, line)
	if err != nil {
		slog.Warn("a provider image's trace line could not be stored", "provider", s.p.name, "error", err)
	}
	return err
}

// limits is the profile's limits block for one operation of p.
func (p *Provider) limits() ContextLimits {
	return ContextLimits{StopSeconds: StopSeconds, OperationSeconds: int(p.timeout / time.Second), MaxFiles: MaxFiles,
		MaxFileBytes: MaxFileBytes, MaxResultBytes: MaxResultBytes, MaxStateBytes: MaxStateBytes,
		MaxLifetimeSeconds: int64(p.maxLifetime / time.Second)}
}

// locatorOf is the request's locator: a secret's source without its
// #field, or a credential's path as it is (provider-contract.md §5.2).
func locatorOf(ref provider.Ref) string {
	if ref.Kind != provider.KindSecret {
		return ref.Locator
	}
	locator, _, _ := strings.Cut(ref.Locator, "#")
	return locator
}

func fieldOf(ref provider.Ref) string {
	if ref.Kind != provider.KindSecret {
		return ""
	}
	_, field, _ := strings.Cut(ref.Locator, "#")
	return field
}

func paramsOf(ref provider.Ref) map[string]string {
	if ref.Params == nil {
		return map[string]string{}
	}
	return maps.Clone(ref.Params)
}
