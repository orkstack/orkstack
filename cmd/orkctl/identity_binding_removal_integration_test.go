//go:build integration

package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// lockedBuffer is a process's output, read while it runs.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// watcher is an orkctl run watch left running against one replica.
type watcher struct {
	out, err lockedBuffer
	done     chan struct{}
	exit     error
}

func (s *identityStack) watch(addr, token, id string) *watcher {
	s.t.Helper()
	w := &watcher{done: make(chan struct{})}
	cmd := exec.CommandContext(s.ctx, s.orkctl, "-n", "default", "run", "watch", id, "--server", "http://"+addr)
	cmd.Dir, cmd.Env = s.root, append(testbin.StackEnv(os.Environ()), "ORK_TOKEN_FILE="+token)
	cmd.Stdout, cmd.Stderr = &w.out, &w.err
	if err := cmd.Start(); err != nil {
		s.t.Fatalf("start a watch: %v", err)
	}
	go func() { w.exit = cmd.Wait(); close(w.done) }()
	s.t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-w.done
	})
	return w
}

func (w *watcher) running() bool {
	select {
	case <-w.done:
		return false
	default:
		return true
	}
}

// TestIntegration_ABindingRemovedOnOneReplica is AGENTS.md §11's binding
// removed on one replica: every other replica refuses its principal within
// the refresh interval, and closes the principal's open stream, while a
// principal still bound keeps its own; a replica that cannot refresh its
// access document fails closed, and recovers by itself once it can.
func TestIntegration_ABindingRemovedOnOneReplica(t *testing.T) {
	const refresh, staleLimit = 2 * time.Second, 20 * time.Second
	s := newIdentityStack(t, "ORK_AUTH_POLICY_REFRESH="+refresh.String(), "ORK_AUTH_POLICY_STALE_LIMIT="+staleLimit.String())
	fault := newBucketFault(s.store)
	a := s.addr
	s.replica("ork-b")
	b := s.addr
	on := func(addr, token string, args ...string) (string, string, int) {
		t.Helper()
		full := append(append([]string{}, args...), "--server", "http://"+addr)
		stdout, stderr, code := runBinaryWithEnv(s.ctx, t, s.orkctl, s.root, []string{"ORK_TOKEN_FILE=" + token}, full...)
		fmt.Fprintf(&s.log, "$ orkctl %s  [%s as %s]\n%s(exit %d)\n\n", strings.Join(args, " "), addr, filepath.Base(token), stdout+stderr, code)
		return stdout, stderr, code
	}

	sign := func(sub string) string {
		t.Helper()
		path := filepath.Join(filepath.Dir(s.token), sub+".token")
		if _, stderr, code := runBinary(s.ctx, t, testbin.Path(t, "./test/tools/devtoken"), s.root, "sign", "-dir", filepath.Dir(s.token),
			"-iss", "orkstack-dev", "-aud", "orkstack", "-sub", sub, "-ttl", "1h", "-out", path); code != 0 {
			t.Fatalf("devtoken: exit %d: %s", code, stderr)
		}
		return path
	}
	// reader's binding is removed; keeper's stays, and is the document's
	// alone: it is what a replica that cannot read the document refuses.
	reader, keeper := sign("reader"), sign("keeper")
	s.create("default", "held", orkflowHeader("held", "")+"  - id: approval\n    await:\n      timeout_seconds: 900\n")
	id := s.awaiting("held")
	if _, errOut, code := on(a, s.token, "admin", "binding", "create", "readers", "--role", "viewer", "--scope", "namespace:default",
		"--subject", "claims:dev:sub=reader"); code != 0 {
		t.Fatalf("bind the reader on replica a: %s", errOut)
	}
	// The keeper is bound at the deployment and asks for the Orker
	// inventory, which is decided there and read from the cluster alone: no
	// read of the store stands between its request and the access decision.
	if _, errOut, code := on(a, s.token, "admin", "binding", "create", "keepers", "--role", "viewer", "--scope", "deployment",
		"--subject", "claims:dev:sub=keeper"); code != 0 {
		t.Fatalf("bind the keeper on replica a: %s", errOut)
	}
	s.await("replica b to grant the keeper", func() (bool, string) {
		_, errOut, code := on(b, keeper, "orker", "list")
		return code == 0, errOut
	})
	s.await("replica b to grant the reader", func() (bool, string) {
		_, errOut, code := on(b, reader, "-n", "default", "run", "get", id)
		return code == 0, errOut
	})
	// Both watch the run on replica b; each has its stream open once it has
	// printed the run's events so far.
	theirs, ours := s.watch(b, reader, id), s.watch(b, s.token, id)
	s.await("both streams open", func() (bool, string) {
		return theirs.out.String() != "" && ours.out.String() != "", theirs.err.String() + ours.err.String()
	})

	removed := time.Now()
	if _, errOut, code := on(a, s.token, "admin", "binding", "delete", "readers"); code != 0 {
		t.Fatalf("remove the reader's binding on replica a: %s", errOut)
	}
	s.await("replica b to refuse the reader", func() (bool, string) {
		_, errOut, code := on(b, reader, "-n", "default", "run", "get", id)
		return code != 0, errOut
	})
	select {
	case <-theirs.done:
	case <-time.After(time.Minute):
		t.Fatalf("the reader's stream on replica b is still open a minute after its binding was removed:\n%s", theirs.err.String())
	}
	took := time.Since(removed)
	if theirs.exit == nil {
		t.Fatalf("the reader's watch ended as if the run had: %s", theirs.out.String())
	}
	// Within the refresh interval, plus what one read of the document and
	// one decision take.
	if took > refresh+15*time.Second {
		t.Fatalf("the reader was refused and its stream closed %s after the removal; the refresh is %s", took, refresh)
	}
	if !ours.running() {
		t.Fatalf("the admin's stream, whose binding nobody touched, closed too: %v\n%s", ours.exit, ours.err.String())
	}

	// A replica that cannot read its access document decides from its copy
	// for the stale limit, then from configuration's bindings alone, and
	// recovers once it can read.
	const closed = "only configuration's principals are served"
	fault.awayNow()
	away := time.Now()
	s.await("replica b to refuse the keeper, whose grant the document alone holds", func() (bool, string) {
		_, errOut, code := on(b, keeper, "orker", "list")
		return code != 0 && strings.Contains(errOut, closed), errOut
	})
	if since := time.Since(away); since < staleLimit-refresh {
		t.Fatalf("replica b refused the keeper %s after the store went away, inside its stale limit of %s", since, staleLimit)
	}
	// A namespace's run is never served while its ids cannot be read: its
	// read is refused, explicitly, for every caller.
	for name, token := range map[string]string{"the keeper": keeper, "the admin": s.token} {
		if out, errOut, code := on(b, token, "-n", "default", "run", "get", id); code == 0 || !strings.Contains(errOut, "unavailable") {
			t.Fatalf("with the store away, %s's run get answered (exit %d):\n%s%s", name, code, out, errOut)
		}
	}
	// The fallback: the admin configuration names is still served.
	if _, errOut, code := on(b, s.token, "orker", "list"); code != 0 {
		t.Fatalf("with the document unreadable, the admin auth.admins names was refused: %s", errOut)
	}
	if fault.refusedCount() == 0 {
		t.Fatal("the store refused nothing while it was away")
	}
	fault.back()
	s.await("replica b to recover by itself", func() (bool, string) {
		_, errOut, code := on(b, keeper, "orker", "list")
		return code == 0, errOut
	})
	s.approve(id, "dana")
}
