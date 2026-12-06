package orker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// What an event source's instance holds beside its secrets, for as long as it
// runs (docs/TASK_IDENTITY.md, "An event source's instance"): the identity
// tokens and the credentials its source declares, kept under its workspace
// where a task finds them, /orkstack/identity and /orkstack/credentials, and
// refreshed by the machinery a task's are.

const (
	instanceIdentityDir    = "identity"
	instanceCredentialsDir = "credentials"
)

// holdings is the part of instanceGrants that outlives the instance's setup.
// Every method of instanceGrants that uses it is safe on a nil instanceGrants
// and on one that declares nothing.
type holdings struct {
	d      *OCIDispatcher
	ref    *orkstackv1.InstanceRef
	spec   *eventsources.ServiceSpec
	root   string
	logger *slog.Logger

	// clock is the refresher's; nil is the system's, a test's seam.
	clock identityClock
	// onExpired, when set, hears a best_effort token that expired
	// unrefreshed, beside the log.
	onExpired func(name string)

	// engine keeps the credentials, and the logins they are issued through,
	// open until close; masker is where it hands values to mask.
	engine *provider.Engine
	masker *collectingMasker
	creds  []provider.CredentialSpec

	refresher *identityRefresher
	// identityDir and credentialsDir are what the container mounts, "" for
	// none declared, set once they are written.
	identityDir, credentialsDir string

	// running is set once the loops start: from then a mint's refusal is a
	// refresh's, not a start's.
	running atomic.Bool

	mu      sync.Mutex
	started bool
	shut    bool
	cancel  context.CancelFunc
	onStop  func(*instanceFailure)
	stopped *instanceFailure
	told    bool
	closing atomic.Bool
	loops   sync.WaitGroup

	// closeBound is how long close waits for the loops to end; zero is
	// instanceEnds, the bound the conversation's own loop is given. stuck says
	// it was passed, and settled closes when the loops have ended at last.
	closeBound time.Duration
	stuck      atomic.Bool
	settled    chan struct{}

	// maskText masks a line of the credentials engine's before it is logged;
	// nil until the instance's mask is known, and pending holds what was said
	// before.
	maskText func(string) string
	pending  []string

	// engineDone and refresherDone close when the loop of each has ended (or
	// at close, for one that never started); closed when close is done.
	engineDone, refresherDone, closed chan struct{}
}

// prepare gives the holdings what they need to be put in place and kept.
func (g *holdings) prepare(d *OCIDispatcher, ref *orkstackv1.InstanceRef, spec *eventsources.ServiceSpec, root string, logger *slog.Logger) {
	g.d, g.ref, g.spec, g.root, g.logger = d, ref, spec, root, logger
	g.engineDone, g.refresherDone, g.closed, g.settled = make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
}

// keep takes the engine that keeps the credentials, which close ends.
func (g *holdings) keep(engine *provider.Engine, masker *collectingMasker, creds []provider.CredentialSpec) {
	g.engine, g.masker, g.creds = engine, masker, creds
}

// engineHooks are what the credentials' engine calls: its stop is the
// instance's.
func (g *holdings) engineHooks() provider.Hooks {
	return provider.Hooks{
		Stop:     g.credentialStopped,
		TaskLine: g.taskLine,
	}
}

// pendingLinesMax bounds what is kept of what the engine said before the
// instance's mask was known.
const pendingLinesMax = 64

// taskLine logs one line of the credentials engine's, through the instance's
// mask: a line said before the mask exists waits for it.
func (g *holdings) taskLine(line string) {
	g.mu.Lock()
	mask := g.maskText
	if mask == nil {
		if len(g.pending) < pendingLinesMax {
			g.pending = append(g.pending, line)
		}
		g.mu.Unlock()
		return
	}
	g.mu.Unlock()
	g.logger.Info("an instance's credentials", "line", mask(line))
}

// masksWith is how lines are masked from now on, and says what waited.
func (g *holdings) masksWith(mask identityMasker) {
	text := func(string) string { return "[a line that could not be masked was not logged]" }
	if m, ok := mask.(interface{ text(string) string }); ok {
		text = m.text
	}
	g.mu.Lock()
	g.maskText = text
	pending := g.pending
	g.pending = nil
	g.mu.Unlock()
	for _, line := range pending {
		g.logger.Info("an instance's credentials", "line", text(line))
	}
}

func (g *holdings) systemClock() identityClock {
	if g.clock != nil {
		return g.clock
	}
	return systemIdentityClock{}
}

// readMint is the instance's reading of a failed identity mint: asked again,
// never stopped for it, except that this Orker may not mint at the source's
// pool, which ends a start.
func (g *holdings) readMint(err error) mintAnswer {
	// What refuses this Orker itself is counted as a task's is.
	if how := mapMintAnswer(err, g.d.BuildID).Count; how != "" {
		identityObserverOr(g.d.Identities).EngineRefused(how)
	}
	ans := mapInstanceMintAnswer(err, !g.running.Load())
	then := mintAskAgain
	if ans.end {
		then = mintEnd
	}
	return mintAnswer{Reason: ans.reason, Category: CategoryFor(ans.reason), Then: then, Message: ans.message}
}

// activate puts the declared identities and credentials in place under the
// instance's workspace, which exists: the first tokens are asked until they
// are issued or the setup budget ends, the credentials issued through the
// logins held. Everything is masked in mask before it is written. A failure
// leaves files the workspace's removal takes.
func (g *instanceGrants) activate(ctx context.Context, mask identityMasker) *instanceFailure {
	if g == nil || g.d == nil {
		return nil
	}
	if g.masker != nil {
		g.masker.attach(mask)
	}
	g.masksWith(mask)
	if len(g.spec.Identities) > 0 {
		if f := g.setupIdentities(ctx, mask); f != nil {
			return f
		}
	}
	if len(g.creds) > 0 {
		dir := filepath.Join(g.root, instanceCredentialsDir)
		if err := os.Mkdir(dir, 0o700); err != nil {
			return instanceFail(eventsources.ReasonServiceHostStalled, "its credentials directory could not be made: %s", errorKind(err))
		}
		budget, cancel := context.WithTimeout(ctx, g.d.identityConfig.SetupBudget)
		defer cancel()
		if err := g.engine.Issue(budget); err != nil {
			return credentialFailure(ctx, err)
		}
		if err := os.Chmod(dir, 0o555); err != nil {
			return instanceFail(eventsources.ReasonServiceHostStalled, "its credentials directory could not be sealed: %s", errorKind(err))
		}
		g.credentialsDir = dir
	}
	return nil
}

func (g *holdings) setupIdentities(ctx context.Context, mask identityMasker) *instanceFailure {
	d := g.d
	dir := filepath.Join(g.root, instanceIdentityDir)
	stalled := func(what string, err error) *instanceFailure {
		return instanceFail(eventsources.ReasonServiceHostStalled, "%s: %s", what, errorKind(err))
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return stalled("its identity directory could not be made", err)
	}
	files := make(map[string]*identityFiles, len(g.spec.Identities))
	required := make(map[string]bool, len(g.spec.Identities))
	// One request serves the setup and every refresh: what it asks is fixed
	// by the spec its digest names. A per-refresh field would need its own.
	req := &orkstackv1.MintAttemptTokensRequest{Instance: g.ref, ServiceSpecSha256: g.ref.GetServiceDigest()}
	for _, id := range g.spec.Identities {
		if _, twice := files[id.Name]; twice {
			return instanceFail(eventsources.ReasonIdentityUnavailable, "identity %q is declared twice", id.Name)
		}
		f, err := newIdentityFiles(dir, id.Name)
		if err != nil {
			return stalled(fmt.Sprintf("identity %q's directory could not be made", id.Name), err)
		}
		files[id.Name] = f
		// Anything but best_effort is required, an unknown word included, so it
		// fails closed; ReadServiceSpec refuses such a word before this.
		required[id.Name] = orkstackv1.RefreshPolicy(orkstackv1.RefreshPolicy_value[id.Refresh]) != orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT
		req.Tokens = append(req.Tokens, &orkstackv1.TokenRequest{Name: id.Name, Audience: id.Audience})
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		return stalled("its identity directory could not be sealed", err)
	}
	cfg := d.identityConfig
	logger := g.logger
	g.refresher = &identityRefresher{
		files: files,
		mint: func(ctx context.Context) (*orkstackv1.MintAttemptTokensResponse, error) {
			return d.identityMint(ctx, req)
		},
		masker: mask, clock: g.systemClock(), draw: rand.Float64,
		retryMin: cfg.RetryMin, setupBudget: cfg.SetupBudget, maxSkew: cfg.MaxClockSkew, maskGrace: cfg.MaskGrace,
		orkerBuild: d.BuildID, required: required, observe: d.Identities, reading: g.readMint, logger: logger,
		onSkew: func(skew time.Duration) {
			logger.Warn("the engine's clock and this Orker's are apart", "skew", skew)
		},
		onClock: func(agreed bool) {
			if support := d.identity.Load(); support != nil {
				if agreed {
					support.ClockAgreed()
				} else {
					support.ClockSkewed()
				}
			}
		},
		onRevoked: func(reason string) {
			logger.Warn("a best_effort identity of an instance was refused and is no longer refreshed", "reason", reason)
		},
		onExpired: func(name string) {
			logger.Warn("an instance's identity token expired unrefreshed; it is refresh: best_effort, so the instance runs on", "identity", name)
			if g.onExpired != nil {
				g.onExpired(name)
			}
		},
	}
	if f := g.refresher.Setup(ctx); f != nil {
		return identityEnd(f, false)
	}
	g.identityDir = dir
	return nil
}

// dirs are the directories the container mounts, "" for one not held.
func (g *instanceGrants) dirs() (identityDir, credentialsDir string) {
	if g == nil {
		return "", ""
	}
	return g.identityDir, g.credentialsDir
}

// start runs the refreshers beside the container, until close, and calls
// onStop once with why the instance must stop, if it must.
func (g *instanceGrants) start(ctx context.Context, onStop func(*instanceFailure)) {
	if g == nil || g.d == nil {
		return
	}
	g.mu.Lock()
	if g.started || g.shut {
		g.mu.Unlock()
		return
	}
	g.started = true
	runCtx, cancel := context.WithCancel(ctx)
	g.cancel, g.onStop = cancel, onStop
	g.running.Store(true)
	if g.refresher != nil {
		g.loops.Go(func() {
			defer close(g.refresherDone)
			if f := g.refresher.Run(runCtx); f != nil && runCtx.Err() == nil {
				g.stop(identityEnd(f, true))
			}
		})
	} else {
		close(g.refresherDone)
	}
	if g.engine != nil && len(g.creds) > 0 {
		g.loops.Go(func() {
			defer close(g.engineDone)
			g.engine.Run(runCtx)
		})
	} else {
		close(g.engineDone)
	}
	g.mu.Unlock()
	g.tell()
}

// credentialStopped is the credentials' engine stopping the instance: a
// required credential or login that cannot be kept.
func (g *holdings) credentialStopped(f provider.Failure) {
	g.stop(credentialEnd(f))
}

// stop records why the instance must stop, the first only, and tells it.
func (g *holdings) stop(f *instanceFailure) {
	g.mu.Lock()
	if g.stopped == nil {
		g.stopped = f
	}
	g.mu.Unlock()
	g.tell()
}

// tell calls onStop once, when there is one and a stop for it.
func (g *holdings) tell() {
	g.mu.Lock()
	onStop, f := g.onStop, g.stopped
	if onStop == nil || f == nil || g.told {
		g.mu.Unlock()
		return
	}
	g.told = true
	g.mu.Unlock()
	onStop(f)
}

// close ends the loops, waits for them up to a bound, and closes the logins
// the credentials were issued through. It is safe to ask again, and on a hold
// that declared nothing; a second caller waits for the first to be done. It
// says whether the loops ended: false means one outlived the bound (a call
// that ignores its context), which may yet write where the workspace is, so
// whoever removes the workspace waits for settled first.
func (g *instanceGrants) close() bool {
	if g == nil || g.d == nil {
		return true
	}
	// The first to ask does it; the others wait on closed, which is a wait on a
	// channel and not on a lock.
	if g.closing.CompareAndSwap(false, true) {
		g.mu.Lock()
		g.shut = true
		cancel, started := g.cancel, g.started
		g.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if !started {
			close(g.refresherDone)
			close(g.engineDone)
		}
		go func() {
			defer close(g.settled)
			g.loops.Wait()
			if g.engine != nil {
				g.engine.Close()
			}
		}()
		bound := g.closeBound
		if bound <= 0 {
			bound = instanceEnds
		}
		select {
		case <-g.settled:
		case <-time.After(bound):
			g.stuck.Store(true)
			g.logger.Warn("what an instance holds did not end within its bound; its workspace is kept until it has", "bound", bound)
		}
		close(g.closed)
	}
	<-g.closed
	return !g.stuck.Load()
}

// identityEnd is a refresher's failure, as the instance's: the reason where
// the instance has one, and otherwise what its stage of life says.
func identityEnd(f *Failure, running bool) *instanceFailure {
	if _, known := eventsources.LookupInstanceEnd(f.Reason); known {
		return &instanceFailure{Reason: f.Reason, Detail: f.Message}
	}
	reason := eventsources.ReasonIdentityUnavailable
	if running {
		reason = eventsources.ReasonIdentityRefreshFailed
	}
	return &instanceFailure{Reason: reason, Cause: f.Reason, Detail: f.Message}
}

// credentialEnd is the credentials' engine's stop, as the instance's.
func credentialEnd(f provider.Failure) *instanceFailure {
	if _, known := eventsources.LookupInstanceEnd(f.Reason); known {
		return &instanceFailure{Reason: f.Reason, Detail: f.Detail}
	}
	return &instanceFailure{Reason: eventsources.ReasonCredentialRefreshFailed, Cause: f.Reason, Detail: f.Detail}
}

// credentialFailure is the issue of a credential failing at setup.
func credentialFailure(ctx context.Context, err error) *instanceFailure {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
		return engineFailure(ctx, err)
	}
	if f, ok := errors.AsType[*provider.Failure](err); ok {
		return credentialEnd(*f)
	}
	return instanceFail(eventsources.ReasonCredentialRefreshFailed, "its credentials could not be issued: %v", err)
}
