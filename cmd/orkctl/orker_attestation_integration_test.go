//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/bootwait"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/portreserve"
	"github.com/orkstack/orkstack/internal/testsupport/spiretest"
)

// E63b and E63o, out of process (e63-design.md §9.3): real ork and orker
// processes with orkctl as the admin, an attestor that is a real Kubernetes
// API server or a real SPIRE, and no identity provider of our own.
//
// What these cannot ask is stated where it is left out. A refusal of a mint
// or a commit needs a task attempt the cluster says the caller holds, so a
// whole run of a task that holds an identity: MintAtAttestedPool (§9.5) runs
// one, and reads the refused mint's audit record. The others ask GetSignin
// (permissions and orker_refusals) and ExplainAccess instead, which decide
// by the same policy, and say so; the counter ork.auth.orker_unattested and
// the refusal of a widened caller under a mode record (recordRefuses) are
// read by none.

// TestIntegration_OrkerAttestation: a real engine and real Orkers whose
// credentials are pods' service-account tokens of a real API server.
func TestIntegration_OrkerAttestation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Minute)
	defer cancel()
	cluster := startAttestCluster(ctx, t)

	// Kubernetes: an Orker boots on a pod-bound token in its token_file, the
	// engine names its attestor and its per-pod Orker id, and the inventory
	// row, read over the Orker's own control channel, says the same
	// (e63-design.md §9.3, verify E63-10). About two minutes.
	t.Run("Kubernetes", func(t *testing.T) {
		s := newAttestStack(ctx, t, "kubernetes", cluster.issuerDoc())
		e := s.startEngine(t, "ork", engineSpec{mode: "enforce", rung: "observe", orkers: []orkerEntry{saEntry("gpu", "orker")}})
		pod := cluster.newPod(ctx, t, "orker")
		p := s.startOrker(t, "orker-pod", pod.orkerID(), "gpu", pod.file, "kubernetes", e.addr)
		row := s.awaitOrker(t, e.addr, p, pod.orkerID(), func(o *orkstackv1.Orker) bool { return o.GetAttestor() != "" })
		if row.GetAttestor() != "kubernetes" || row.GetPrincipalId() != pod.principal() || row.GetPool() != "gpu" {
			t.Fatalf("the inventory row says attestor %q, principal %q, pool %q; want kubernetes, %q, gpu",
				row.GetAttestor(), row.GetPrincipalId(), row.GetPool(), pod.principal())
		}

		who := s.mustWhoami(t, e.addr, pod.file)
		if who.GetAttestor() != "kubernetes" || who.GetOrkerId() != pod.orkerID() || who.GetPrincipalId() != pod.principal() {
			t.Fatalf("GetSignin says attestor %q, Orker %q, principal %q; want kubernetes, %q, %q",
				who.GetAttestor(), who.GetOrkerId(), who.GetPrincipalId(), pod.orkerID(), pod.principal())
		}
		if !strings.Contains(who.GetOrkerId(), "/") {
			t.Fatalf("the derived Orker id %q has no /", who.GetOrkerId())
		}
		requireHoldsFour(t, "the attested pod", who, "gpu")

		// Controls, in the same window: a token of the same service account
		// that names no pod is refused, and a static credential is a
		// principal with no attestor.
		_, err := s.whoami(e.addr, pod.unboundTokenFile(ctx, t))
		requireCode(t, "a token naming no pod", err, connect.CodeUnauthenticated)
		static := s.mustWhoami(t, e.addr, s.staticFile)
		if static.GetAttestor() != "" || static.GetOrkerId() != s.staticID {
			t.Errorf("a static credential answers attestor %q, Orker %q; want none, %q", static.GetAttestor(), static.GetOrkerId(), s.staticID)
		}
	})

	// EnforceRefusesStatic: under enforce a static credential of an attested
	// pool is refused its four permissions, and an Orker that boots with it
	// does not start. The spec asks a mint (P13b): none can be asked of a
	// task attempt that does not exist, so this asks GetSignin and
	// ExplainAccess, which the mint's step 3 decides by (authz.Authorize),
	// and has no audit record to read. About four minutes.
	t.Run("EnforceRefusesStatic", func(t *testing.T) {
		s := newAttestStack(ctx, t, "enforce", cluster.issuerDoc())
		entries := []orkerEntry{staticEntry("gpu"), saEntry("gpu", "orker")}
		observing := s.startEngine(t, "ork-observe", engineSpec{mode: "enforce", rung: "observe", orkers: entries})
		podA := cluster.newPod(ctx, t, "orker")
		staticProc := s.startOrker(t, "orker-static", s.staticID, "gpu", s.staticFile, "", observing.addr)
		attestedProc := s.startOrker(t, "orker-attested", podA.orkerID(), "gpu", podA.file, "kubernetes", observing.addr)

		// Under observe both booted, and each reports its own credential.
		staticRow := s.awaitOrker(t, observing.addr, staticProc, s.staticID, func(o *orkstackv1.Orker) bool { return o.GetAttestor() != "" })
		attestedRow := s.awaitOrker(t, observing.addr, attestedProc, podA.orkerID(), func(o *orkstackv1.Orker) bool { return o.GetAttestor() != "" })
		if staticRow.GetAttestor() != "none" || attestedRow.GetAttestor() != "kubernetes" {
			t.Fatalf("under observe the rows say %q and %q; want none and kubernetes", staticRow.GetAttestor(), attestedRow.GetAttestor())
		}
		for who, file := range map[string]string{"the static Orker": s.staticFile, "the attested Orker": podA.file} {
			requireHoldsFour(t, who+" under observe", s.mustWhoami(t, observing.addr, file), "gpu")
		}

		// The move to enforce is a restart of the engine, on a port of its own;
		// the running Orkers keep asking the old one, so their own checks are
		// driven below, in process.
		observing.stop()
		e := s.startEngine(t, "ork-enforce", engineSpec{mode: "enforce", rung: "enforce", orkers: entries})

		static := s.mustWhoami(t, e.addr, s.staticFile)
		requireRefusedAt(t, "the static credential under enforce", static, "gpu")
		attested := s.mustWhoami(t, e.addr, podA.file)
		requireHoldsFour(t, "the attested Orker under enforce, the control", attested, "gpu")
		if static.GetAttestor() != "" || attested.GetAttestor() != "kubernetes" {
			t.Errorf("attestors %q and %q; want none and kubernetes", static.GetAttestor(), attested.GetAttestor())
		}

		denied := s.explain(e.addr, static.GetPrincipalId(), "identity.token.mint", "gpu")
		if !strings.HasPrefix(denied, "denied (ORKER_NOT_ATTESTED)") {
			t.Errorf("explain of the static principal: %s", denied)
		}
		allowed := s.explain(e.addr, podA.principal(), "identity.token.mint", "gpu")
		if !strings.HasPrefix(allowed, "allowed") {
			t.Errorf("explain of the attested principal, the control: %s", allowed)
		}

		// A static Orker booted now does not start, naming the pool and the
		// reason; the attested Orker booted beside it does, and is listed.
		refusedFile, refusedID := s.signStatic("refused")
		refused := s.startOrker(t, "orker-refused", refusedID, "gpu", refusedFile, "", e.addr)
		podB := cluster.newPod(ctx, t, "orker")
		admitted := s.startOrker(t, "orker-admitted", podB.orkerID(), "gpu", podB.file, "kubernetes", e.addr)
		select {
		case <-refused.exited:
		case <-time.After(bootwait.Deadline):
			t.Fatalf("the static Orker did not refuse to boot; log:\n%s", refused.log.String())
		}
		// slog writes an error's quotes escaped.
		for _, want := range []string{`pool \"gpu\"`, "ORKER_NOT_ATTESTED", "it does not start"} {
			if !strings.Contains(refused.log.String(), want) {
				t.Errorf("the refused Orker's log lacks %q:\n%s", want, refused.log.String())
			}
		}
		row := s.awaitOrker(t, e.addr, admitted, podB.orkerID(), func(o *orkstackv1.Orker) bool { return o.GetAttestor() != "" })
		if row.GetAttestor() != "kubernetes" {
			t.Errorf("the control Orker's row says attestor %q", row.GetAttestor())
		}
		if resp, err := s.listOrkers(e.addr); err != nil || attestOrkerRow(resp, refusedID) != nil {
			t.Errorf("the refused Orker is listed (err %v)", err)
		}

		// The static Orker that was running cordons itself at the third
		// refused check and not before; the attested one never does. Each
		// answered, which is the progress the "not before" rests on.
		static3 := s.checker(t, e.addr, s.staticFile, s.staticID, "gpu")
		attested3 := s.checker(t, e.addr, podA.file, podA.orkerID(), "gpu")
		static3.steps(ctx, 2)
		attested3.steps(ctx, 3)
		if static3.refused() != nil || attested3.refused() != nil {
			t.Fatalf("after two checks: static %v, attested %v; want neither cordoned", static3.refused(), attested3.refused())
		}
		if a, _, answered := static3.support.Credential(); !answered || a != "none" {
			t.Fatalf("the static Orker's checks were not answered (attestor %q, answered %v)", a, answered)
		}
		static3.steps(ctx, 1)
		if c := static3.refused(); c == nil || !strings.Contains(c.Reason, "ORKER_NOT_ATTESTED") {
			t.Fatalf("after three checks the static Orker's cordon is %v; want credential refused, ORKER_NOT_ATTESTED", c)
		}
		if c := attested3.refused(); c != nil {
			t.Fatalf("the attested Orker cordoned itself: %v", c)
		}
		// Its row, from the process that ran under observe, still says none.
		if resp, err := s.listOrkers(e.addr); err != nil || attestOrkerRow(resp, s.staticID).GetAttestor() != "none" {
			t.Errorf("the static Orker's row: %v (err %v); want attestor none", attestOrkerRow(resp, s.staticID), err)
		}
	})

	// ObserveRefusesNothing: the same pair under observe is granted and
	// listed, and the filter keeps what is not attested. The counter
	// ork.auth.orker_unattested is not read: it moves only where a handler
	// authorizes for a task attempt (see the top of this file); ExplainAccess
	// says the same thing (orker_unattested_observed). About three minutes.
	t.Run("ObserveRefusesNothing", func(t *testing.T) {
		s := newAttestStack(ctx, t, "observe", cluster.issuerDoc())
		e := s.startEngine(t, "ork", engineSpec{mode: "enforce", rung: "observe", orkers: []orkerEntry{staticEntry("gpu"), saEntry("gpu", "orker")}})
		pod := cluster.newPod(ctx, t, "orker")
		staticProc := s.startOrker(t, "orker-static", s.staticID, "gpu", s.staticFile, "", e.addr)
		attestedProc := s.startOrker(t, "orker-attested", pod.orkerID(), "gpu", pod.file, "kubernetes", e.addr)
		stoppedFile, stoppedID := s.signStatic("stopped")
		stoppedProc := s.startOrker(t, "orker-stopped", stoppedID, "gpu", stoppedFile, "", e.addr)
		s.awaitOrker(t, e.addr, staticProc, s.staticID, func(o *orkstackv1.Orker) bool { return o.GetAttestor() == "none" })
		s.awaitOrker(t, e.addr, attestedProc, pod.orkerID(), func(o *orkstackv1.Orker) bool { return o.GetAttestor() == "kubernetes" })
		s.awaitOrker(t, e.addr, stoppedProc, stoppedID, func(o *orkstackv1.Orker) bool { return o.GetAttestor() == "none" })

		// The third Orker is killed; the cluster still remembers it polling
		// for up to ninety seconds, and its row is the unreachable one.
		_ = stoppedProc.process.Kill()
		<-stoppedProc.exited
		s.await(t, "the stopped Orker's row to say it could not be asked", func() (bool, string) {
			resp, err := s.listOrkers(e.addr)
			if err != nil {
				return false, err.Error()
			}
			row := attestOrkerRow(resp, stoppedID)
			return row != nil && row.GetUnavailableReason() != "", fmt.Sprint(row)
		})

		// Both are granted, and neither is refused anywhere.
		static := s.mustWhoami(t, e.addr, s.staticFile)
		attested := s.mustWhoami(t, e.addr, pod.file)
		requireHoldsFour(t, "the static Orker under observe", static, "gpu")
		requireHoldsFour(t, "the attested Orker under observe", attested, "gpu")
		if static.GetAttestor() != "" || attested.GetAttestor() != "kubernetes" {
			t.Errorf("attestors %q and %q; want none and kubernetes", static.GetAttestor(), attested.GetAttestor())
		}
		observed := s.explain(e.addr, static.GetPrincipalId(), "identity.token.mint", "gpu")
		if !strings.HasPrefix(observed, "allowed") || !strings.Contains(observed, "orker_unattested_observed") {
			t.Errorf("explain of the static principal under observe: %s", observed)
		}
		if control := s.explain(e.addr, pod.principal(), "identity.token.mint", "gpu"); !strings.HasPrefix(control, "allowed") ||
			strings.Contains(control, "orker_unattested_observed") {
			t.Errorf("explain of the attested principal, the control: %s", control)
		}

		// The filter names the static Orker, keeps the one that could not be
		// asked, and leaves the attested one out.
		resp, err := s.listOrkers(e.addr, "attestor!=kubernetes")
		must.OK(t, err)
		if attestOrkerRow(resp, s.staticID) == nil || attestOrkerRow(resp, stoppedID) == nil || attestOrkerRow(resp, pod.orkerID()) != nil {
			var ids []string
			for _, o := range resp.GetOrkers() {
				ids = append(ids, o.GetOrkerId())
			}
			t.Errorf("--filter attestor!=kubernetes lists %v; want the static Orker and the stopped one, and not %s", ids, pod.orkerID())
		}

		// Checks of a static Orker under observe, six of them and every one
		// answered, cordon nothing.
		check := s.checker(t, e.addr, s.staticFile, s.staticID, "gpu")
		check.steps(ctx, 6)
		if a, _, answered := check.support.Credential(); !answered || a != "none" || check.refused() != nil {
			t.Errorf("after six checks under observe: attestor %q, answered %v, cordon %v", a, answered, check.refused())
		}
	})

	// RevocationWithinRefresh: two pods of one service account; one pod's
	// principal is disabled, and from one refresh interval after the write
	// every request of that Orker is refused, and it cordons itself at the
	// third check. The other pod is served throughout. The Orkers' own
	// processes are not started: their check interval is five minutes with no
	// setting, so the checks are driven in process, with the credentials of
	// two real pods. About two minutes.
	t.Run("RevocationWithinRefresh", func(t *testing.T) {
		s := newAttestStack(ctx, t, "revocation", cluster.issuerDoc())
		e := s.startEngine(t, "ork", engineSpec{mode: "enforce", rung: "enforce", orkers: []orkerEntry{saEntry("gpu", "orker")}})
		revoked := cluster.newPod(ctx, t, "orker")
		kept := cluster.newPod(ctx, t, "orker")
		revokedCheck := s.checker(t, e.addr, revoked.file, revoked.orkerID(), "gpu")
		keptCheck := s.checker(t, e.addr, kept.file, kept.orkerID(), "gpu")
		requireHoldsFour(t, "the first pod before the disable", s.mustWhoami(t, e.addr, revoked.file), "gpu")
		requireHoldsFour(t, "the second pod before the disable", s.mustWhoami(t, e.addr, kept.file), "gpu")
		revokedCheck.steps(ctx, 3)
		keptCheck.steps(ctx, 3)
		if revokedCheck.refused() != nil || keptCheck.refused() != nil {
			t.Fatalf("before the disable: %v, %v", revokedCheck.refused(), keptCheck.refused())
		}

		s.cli(e.addr, "admin", "principal", "disable", revoked.principal())
		wrote := time.Now()
		const refresh = 2 * time.Second // ORK_AUTH_POLICY_REFRESH of the engine
		const slack = 13 * time.Second
		var refusedAfter time.Duration
		s.await(t, "the disabled pod's requests to be refused", func() (bool, string) {
			// The other pod's request is served in every look: the engine
			// was up, and the disable reached one pod.
			if _, err := s.whoami(e.addr, kept.file); err != nil {
				t.Fatalf("the other pod's request, %v after the disable: %v", time.Since(wrote), err)
			}
			who, err := s.whoami(e.addr, revoked.file)
			if err != nil {
				if c := connect.CodeOf(err); c == connect.CodeUnauthenticated || c == connect.CodePermissionDenied {
					refusedAfter = time.Since(wrote)
					return true, ""
				}
				return false, err.Error()
			}
			for _, r := range who.GetOrkerRefusals() {
				if r.GetPool() == "" && r.GetReason() == "PRINCIPAL_DISABLED" {
					if held, _ := holdsOrkerOnly(who, "gpu"); len(held) > 0 {
						return false, fmt.Sprintf("refused, yet holds %v", held)
					}
					refusedAfter = time.Since(wrote)
					return true, ""
				}
			}
			return false, fmt.Sprint(who.GetOrkerRefusals())
		})
		if refusedAfter > refresh+slack {
			t.Errorf("the disabled pod was refused %v after the write; want within one refresh (%v) and %v of slack", refusedAfter, refresh, slack)
		}
		t.Logf("the disabled pod was refused %v after the write", refusedAfter)

		revokedCheck.steps(ctx, 2)
		keptCheck.steps(ctx, 3)
		if revokedCheck.refused() != nil {
			t.Fatalf("the disabled Orker cordoned itself after two refused checks: %v", revokedCheck.refused())
		}
		revokedCheck.steps(ctx, 1)
		if revokedCheck.refused() == nil {
			t.Fatal("the disabled Orker did not cordon itself at its third refused check")
		}
		if keptCheck.refused() != nil {
			t.Fatalf("the other pod's Orker cordoned itself: %v", keptCheck.refused())
		}
		if a, _, answered := keptCheck.support.Credential(); !answered || a != "kubernetes" {
			t.Errorf("the other pod's checks: attestor %q, answered %v", a, answered)
		}
		requireHoldsFour(t, "the other pod after the disable", s.mustWhoami(t, e.addr, kept.file), "gpu")

		// Enabling it again lifts the cordon at the third good check.
		s.cli(e.addr, "admin", "principal", "enable", revoked.principal())
		s.await(t, "the enabled pod to be served", func() (bool, string) {
			who, err := s.whoami(e.addr, revoked.file)
			if err != nil {
				return false, err.Error()
			}
			_, lacking := holdsOrkerOnly(who, "gpu")
			return len(lacking) == 0 && len(who.GetOrkerRefusals()) == 0, fmt.Sprint(who.GetOrkerRefusals())
		})
		revokedCheck.steps(ctx, 3)
		if revokedCheck.refused() != nil {
			t.Errorf("the cordon was not lifted by three good checks: %v", revokedCheck.refused())
		}
	})

	// MintAtAttestedPool (e63-design.md §9.5): the mint itself, at a pool
	// whose record moved from observe to enforce while a run was in flight.
	// - A static Orker that holds an identity task's attempt there is refused
	//   its tokens ORKER_NOT_ATTESTED, audited, and the run ends FAILED.
	// - Once that Orker's own check has heard the refusal, a submit to the
	//   pool is refused POOL_NO_IDENTITY_SUPPORT, naming it and why.
	// - The best effort, stated: with that Orker cordoned by an operator the
	//   probe skips it and the run is admitted; the attested Orker runs it to
	//   SUCCEEDED, which is the control that the engine serves the pool. An
	//   attempt the cordoned Orker's open polls still take fails and is
	//   retried, so the run needs one attempt more than its pollers.
	// The other branch of the gap (uncordoned, the static Orker cordons itself
	// or its task fails as above) is the first part's shape. Up to twelve
	// minutes: the static Orker's check runs every five
	// (orker.IdentitySupportInterval).
	t.Run("MintAtAttestedPool", func(t *testing.T) {
		s := newAttestStack(ctx, t, "mint", cluster.issuerDoc())
		s.scopedStore(t)
		entries := []orkerEntry{staticEntry("gpu"), saEntry("gpu", "orker")}
		// The move from observe to enforce is a restart of the engine; the
		// next takes the address the first had, so the Orkers already
		// running reach it.
		// Reserved, so the restart below binds it again: a port found free on
		// :0 could be handed to another :0 bind while no engine holds it.
		observing := s.startEngine(t, "ork-observe", engineSpec{mode: "enforce", rung: "observe", orkers: entries, addr: portreserve.Addr(t)})
		addr := observing.addr
		staticProc := s.startOrker(t, "orker-static", s.staticID, "gpu", s.staticFile, "", addr)
		s.awaitOrker(t, addr, staticProc, s.staticID, func(o *orkstackv1.Orker) bool { return o.GetIdentitySupported() })

		s.cli(addr, "namespace", "update", "default", "--audience", identityE2EAudience)
		create := func(name, source string) {
			t.Helper()
			path := filepath.Join(t.TempDir(), name+".ork.yaml")
			must.OK(t, os.WriteFile(path, []byte(source), 0o644))
			s.cli(addr, "-n", "default", "orkflow", "create", path)
		}
		get := func(id string) *orkstackv1.Run {
			t.Helper()
			return decodeRun(t, s.cli(addr, "-n", "default", "run", "get", id, "--json"))
		}
		create("gated", orkflowHeader("gated", "")+
			"  - id: approval\n    await:\n      timeout_seconds: 900\n"+
			holdsToken("mint", "    pool: gpu\n    needs:\n      - approval\n"))
		// Why the bound is orker.TaskPollers + 1: a cordon stops new polls,
		// but each of the static Orker's TaskPollers polls already open may
		// still deliver one task (docs/DEPLOY.md), and every such attempt
		// fails IDENTITY_NOT_SERVED, retryable, and polls no more. So at most
		// TaskPollers attempts land on it, and the attempt after them is the
		// attested Orker's however the polls fall.
		relayAttempts := orker.TaskPollers + 1
		create("relay", orkflowHeader("relay", "")+holdsToken("mint", fmt.Sprintf(
			"    pool: gpu\n    retry:\n      maximum_attempts: %d\n      initial_interval_seconds: 1\n", relayAttempts)))

		// Admitted under observe, the static Orker gpu's only one; its
		// identity task waits on the approval while the engine moves to
		// enforce.
		gated := parseRunID(t, s.cli(addr, "-n", "default", "run", "submit", "gated"))
		s.await(t, "the approval to be awaited", func() (bool, string) {
			row := rowIn(get(gated), "approval")
			return row.GetStatus() == orkstackv1.Status_STATUS_AWAITING, row.GetStatus().String()
		})
		observing.stop()
		s.restartEngineAt(t, "ork-enforce", engineSpec{mode: "enforce", rung: "enforce", orkers: entries, addr: addr})
		since := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
		s.cli(addr, "-n", "default", "run", "resolve", gated, "--task", "approval", "--values", `{"ok":true}`)
		s.try(addr, "-n", "default", "run", "watch", gated)
		run := get(gated)
		if run.GetStatus() != orkstackv1.Status_STATUS_FAILED || !strings.Contains(fmt.Sprint(run.GetError(), rowIn(run, "mint")), "ORKER_NOT_ATTESTED") {
			t.Fatalf("the static Orker's run ended %v: %v; tasks %v; want FAILED, ORKER_NOT_ATTESTED", run.GetStatus(), run.GetError(), run.GetTaskRuns())
		}
		trail := s.cli(addr, "--json", "admin", "audit", "--filter", "action=identity.token.refused", "--filter", "at>="+since)
		if !strings.Contains(trail, "ORKER_NOT_ATTESTED") || !strings.Contains(trail, gated) {
			t.Errorf("no audit record of the refused mint names its run and ORKER_NOT_ATTESTED:\n%s", trail)
		}

		// The attested Orker joins the pool; the static one's next check
		// hears the refusal and it says so, while not yet cordoned. Its check
		// runs every five minutes, and one that fell while the engine was
		// restarting heard no answer, so this waits up to twelve.
		podA := cluster.newPod(ctx, t, "orker")
		attestedProc := s.startOrker(t, "orker-attested", podA.orkerID(), "gpu", podA.file, "kubernetes", addr)
		s.awaitOrker(t, addr, attestedProc, podA.orkerID(), func(o *orkstackv1.Orker) bool { return o.GetIdentitySupported() })
		var static *orkstackv1.Orker
		for deadline := time.Now().Add(12 * time.Minute); ; {
			resp, err := s.listOrkers(addr)
			if err == nil {
				static = attestOrkerRow(resp, s.staticID)
			}
			if static != nil && !static.GetIdentitySupported() && strings.Contains(static.GetIdentityUnsupportedReason(), "not attested") {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("the static Orker never said it is not attested: %v (err %v)", static, err)
			}
			select {
			case <-staticProc.exited:
				t.Fatalf("the static Orker exited; log:\n%s", staticProc.log.String())
			case <-time.After(5 * time.Second):
			}
		}
		if static.GetCordoned() {
			t.Fatalf("the static Orker cordoned itself before the submit could be asked: %v", static)
		}
		_, stderr, code := s.try(addr, "-n", "default", "run", "submit", "relay")
		for _, want := range []string{"POOL_NO_IDENTITY_SUPPORT", s.staticID, "not attested"} {
			if code == 0 || !strings.Contains(stderr, want) {
				t.Errorf("a submit to a pool with an unattested Orker (exit %d) does not say %q: %s", code, want, stderr)
			}
		}

		// The gap: cordoned by its operator, the static Orker is not asked,
		// and the run is admitted; the attested Orker runs it.
		s.cli(addr, "orker", "cordon", s.staticID, "--reason", "not attested")
		s.await(t, "the cordon to be listed", func() (bool, string) {
			resp, err := s.listOrkers(addr)
			if err != nil {
				return false, err.Error()
			}
			row := attestOrkerRow(resp, s.staticID)
			return row.GetCordoned(), fmt.Sprint(row)
		})
		relay := parseRunID(t, s.cli(addr, "-n", "default", "run", "submit", "relay"))
		s.try(addr, "-n", "default", "run", "watch", relay)
		if run := get(relay); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("the attested Orker's run ended %v: %v; tasks %v", run.GetStatus(), run.GetError(), run.GetTaskRuns())
		}
	})
}

// TestIntegration_OrkerAttestedBySPIRE: an Orker whose credential is the
// JWT-SVID file spiffe-helper keeps, from a real SPIRE; the engine reads the
// helper's bundle file as its keys. About two minutes.
func TestIntegration_OrkerAttestedBySPIRE(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	sp, err := spiretest.Start(ctx, t, spiretest.Options{Root: repoRoot(t), WorkloadPath: "/orkers/main/o1",
		ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	if errors.Is(err, spiretest.ErrNoImage) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	prefix := "spiffe://" + sp.TrustDomain + "/orkers/"
	s := newAttestStack(ctx, t, "spire", spireIssuerDoc(sp, prefix))
	e := s.startEngine(t, "ork", engineSpec{mode: "enforce", rung: "observe",
		orkers: []orkerEntry{{subject: "claims:spire:sub=" + prefix + "main/*", pool: "main", attested: "spiffe"}}})

	// The Orker id is the SVID's path under the prefix; the helper rewrites
	// the file as the SVID rotates, and the Orker reads it at every request.
	const orkerID = "spire/main/o1"
	p := s.startOrker(t, "orker-spire", orkerID, "main", sp.SVIDPath, "spiffe", e.addr)
	row := s.awaitOrker(t, e.addr, p, orkerID, func(o *orkstackv1.Orker) bool { return o.GetAttestor() != "" })
	if row.GetAttestor() != "spiffe" || row.GetPrincipalId() != "service:spire:"+sp.SPIFFEID {
		t.Fatalf("the inventory row says attestor %q, principal %q; want spiffe, %q", row.GetAttestor(), row.GetPrincipalId(), "service:spire:"+sp.SPIFFEID)
	}
	who := s.mustWhoami(t, e.addr, sp.SVIDPath)
	if who.GetAttestor() != "spiffe" || who.GetOrkerId() != orkerID || who.GetPrincipalId() != "service:spire:"+sp.SPIFFEID {
		t.Fatalf("GetSignin says attestor %q, Orker %q, principal %q", who.GetAttestor(), who.GetOrkerId(), who.GetPrincipalId())
	}
	requireHoldsFour(t, "the SPIFFE Orker", who, "main")
	// Control, in the same window: a static credential is no attestor's.
	if static := s.mustWhoami(t, e.addr, s.staticFile); static.GetAttestor() != "" {
		t.Errorf("a static credential answers attestor %q", static.GetAttestor())
	}
}

// TestIntegration_ModeRecord_LowerAttestationReplicaRefused: under an
// enforce record an engine below it refuses to boot, one with other subjects
// boots and grants at most what both grant, and a lowering by command lets
// the lower one boot. The raise takes a little over a minute (it reads the
// fleet again a minute after its write); about four minutes in all.
func TestIntegration_ModeRecord_LowerAttestationReplicaRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	cluster := startAttestCluster(ctx, t)
	s := newAttestStack(ctx, t, "record-lower", cluster.issuerDoc())
	recorded := []orkerEntry{saEntry("gpu", "orker"), saEntry("gpu", "orker2"), saEntry("build", "builder")}
	record := engineSpec{mode: "enforce", rung: "enforce", orkers: recorded}

	a := s.startEngine(t, "ork-A", record)
	out := s.raiseOK(t, a.addr)
	if !strings.Contains(out, "raised from off to enforce") || !strings.Contains(out, "build, gpu") {
		t.Fatalf("raise said %q", out)
	}

	// Refused: observe under an enforce record, and enforce with a pool fewer.
	// The control boots in the same window: an engine configured at the record.
	control := s.startEngine(t, "ork-control", record)
	s.expectRefusedBoot(t, "ork-observe", engineSpec{mode: "enforce", rung: "observe", orkers: recorded},
		`records Orker attestation \"enforce\"`, `auth.orker_attestation is \"observe\"`)
	s.expectRefusedBoot(t, "ork-fewer", engineSpec{mode: "enforce", rung: "enforce", orkers: recorded[:2]},
		`attests pool \"build\"`, "orkctl admin auth lower --orker-attestation")

	// A narrower subject for gpu boots, lags, and refuses what only the
	// record lists, unavailable (a sub the record lists and this engine's
	// configuration lacks); what both list is served. Another engine of the
	// record's own configuration serves both, the control.
	pod1 := cluster.newPod(ctx, t, "orker")
	pod2 := cluster.newPod(ctx, t, "orker2")
	narrow := s.startEngine(t, "ork-narrow", engineSpec{mode: "enforce", rung: "enforce",
		orkers: []orkerEntry{saEntry("gpu", "orker"), saEntry("build", "builder")}})
	requireHoldsFour(t, "the narrower engine, a subject both list", s.mustWhoami(t, narrow.addr, pod1.file), "gpu")
	_, err := s.whoami(narrow.addr, pod2.file)
	requireCode(t, "the narrower engine, a subject only the record lists", err, connect.CodeUnavailable)
	for _, pod := range []*attestPod{pod1, pod2} {
		requireHoldsFour(t, "an engine at the record, the control", s.mustWhoami(t, control.addr, pod.file), "gpu")
	}
	if status := s.cli(narrow.addr, "admin", "auth", "status"); !strings.Contains(status, "attestation lag: gpu") {
		t.Errorf("the narrower engine's status lacks the lag: %s", status)
	}

	// A wider subject boots too and says it lags; its own configuration
	// authenticates the widened caller, which the record's engines do not
	// know. (That its mint or commit is then refused unavailable is
	// recordRefuses', reached only by a task attempt's call; not asked here.)
	pod3 := cluster.newPod(ctx, t, "orker3")
	wide := s.startEngine(t, "ork-wide", engineSpec{mode: "enforce", rung: "enforce",
		orkers: append([]orkerEntry{saEntry("gpu", "orker3")}, recorded...)})
	if status := s.cli(wide.addr, "admin", "auth", "status"); !strings.Contains(status, "attestation lag: gpu") {
		t.Errorf("the wider engine's status lacks the lag: %s", status)
	}
	if who := s.mustWhoami(t, wide.addr, pod3.file); who.GetAttestor() != "kubernetes" {
		t.Errorf("the wider engine answers the widened caller's attestor %q", who.GetAttestor())
	}
	_, err = s.whoami(control.addr, pod3.file)
	requireCode(t, "an engine at the record, the widened caller", err, connect.CodeUnauthenticated)

	// After the lowering, the observe engine boots, with no restart of the
	// others. The lowering is a command, and says what to do next.
	lowered := s.cli(a.addr, "admin", "auth", "lower", "--orker-attestation", "observe")
	if !strings.Contains(lowered, "lowered from enforce to observe") {
		t.Fatalf("lower said %q", lowered)
	}
	s.startEngine(t, "ork-observe-after", engineSpec{mode: "enforce", rung: "observe", orkers: recorded})
}

// TestIntegration_ModeRecord_TypoReplicaChangesNoPeer: under an observe
// record for gpu, a replica configured to attest main too (a typo) boots and
// warns, changes the record and no peer, and a raise asked of either replica
// is refused naming the other, under auth.mode observe and again under
// enforce. A static Orker of main is granted by the first replica; the typo
// replica counts it as unattested, which is read from ExplainAccess, not from
// the counter (see the top of this file). The raise takes a little over a
// minute; about four minutes in all.
func TestIntegration_ModeRecord_TypoReplicaChangesNoPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	cluster := startAttestCluster(ctx, t)
	s := newAttestStack(ctx, t, "record-typo", cluster.issuerDoc())
	first := []orkerEntry{staticEntry("gpu"), saEntry("gpu", "orker"), staticEntry("main")}
	typo := append(append([]orkerEntry{}, first...), saEntry("main", "builder"))
	firstSpec := func(mode string) engineSpec { return engineSpec{mode: mode, rung: "observe", orkers: first} }
	typoSpec := func(mode string) engineSpec { return engineSpec{mode: mode, rung: "observe", orkers: typo} }

	a := s.startEngine(t, "ork-A", firstSpec("observe"))
	s.raiseOK(t, a.addr)
	etag := s.recordEtag(a.addr)

	b := s.startEngine(t, "ork-B", typoSpec("observe"))
	if !strings.Contains(b.log.String(), "Orker attestation differs from the mode record") {
		t.Errorf("the typo replica did not warn that its attestation differs from the record; log:\n%s", b.log.String())
	}

	// The record is unchanged, by either replica's read.
	for name, e := range map[string]*attestEngine{"A": a, "B": b} {
		if got := s.recordEtag(e.addr); got != etag {
			t.Errorf("the record's etag read through %s is %q, was %q", name, got, etag)
		}
	}
	// A raise asked of either, under auth.mode observe, is refused naming the other.
	s.requireRaiseRefusedNaming(t, a, b)
	s.requireRaiseRefusedNaming(t, b, a)

	// A static Orker of main is granted its commit by the first replica;
	// the typo replica, asked the same, counts it unattested under observe.
	static := s.mustWhoami(t, a.addr, s.staticFile)
	if !strings.Contains(strings.Join(heldAt(static, "main"), " "), "task.result.commit") {
		t.Fatalf("the first replica does not grant a static Orker of main task.result.commit: %v", static.GetPermissions())
	}
	granted := s.explain(a.addr, static.GetPrincipalId(), "task.result.commit", "main")
	if !strings.HasPrefix(granted, "allowed") || strings.Contains(granted, "orker_unattested_observed") {
		t.Errorf("the first replica's explanation: %s", granted)
	}
	counted := s.explain(b.addr, static.GetPrincipalId(), "task.result.commit", "main")
	if !strings.HasPrefix(counted, "allowed") || !strings.Contains(counted, "orker_unattested_observed") {
		t.Errorf("the typo replica's explanation, the control: %s", counted)
	}
	if got := s.recordEtag(a.addr); got != etag {
		t.Errorf("the record changed to %q", got)
	}

	// Under enforce, restarted, a raise asked at once, before any fleet
	// report has run, is refused the same way.
	a.stop()
	b.stop()
	a2 := s.startEngine(t, "ork-A2", firstSpec("enforce"))
	b2 := s.startEngine(t, "ork-B2", typoSpec("enforce"))
	s.requireRaiseRefusedNaming(t, a2, b2)
	s.requireRaiseRefusedNaming(t, b2, a2)
}

// requireRaiseRefusedNaming asks `raise` of from and requires it to be
// refused, naming other by the identity it says on the presence channel (its
// process id first).
func (s *attestStack) requireRaiseRefusedNaming(t *testing.T, from, other *attestEngine) {
	t.Helper()
	// An engine that has only just started may not be on the presence
	// channel yet: that answer is "try again", never the refusal under test.
	var stderr string
	var code int
	s.await(t, "a raise to be answered with a refusal", func() (bool, string) {
		_, stderr, code = s.raise(from.addr)
		return !strings.Contains(stderr, "try again"), stderr
	})
	want := fmt.Sprintf("%d@", other.process.Pid)
	if code == 0 || !strings.Contains(stderr, "not every engine holds this engine's Orker attestation") || !strings.Contains(stderr, want) {
		t.Errorf("a raise through %s (pid %d): exit %d, %s; want a refusal naming %s",
			from.name, from.process.Pid, code, stderr, want)
	}
}
