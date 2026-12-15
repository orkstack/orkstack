//go:build integration

package orker_test

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// These tests are orker.secrets.dir on a real daemon and a real tmpfs: an
// attempt's secret lies on memory, out of its work root, its container reads
// it through the bind, and what a killed Orker left there goes at its
// replacement's boot (docs/DEPLOY.md, orker.secrets.dir).

// memorySecretsRoot is an absolute orker.secrets.dir of the test's own: a
// directory on /dev/shm, the Orker's own at 0700. /dev/shm is tmpfs on every
// Linux host the proofs run on; one that is not fails the test, never skips.
func memorySecretsRoot(t *testing.T) string {
	t.Helper()
	var fs unix.Statfs_t
	if err := unix.Statfs("/dev/shm", &fs); err != nil || int64(fs.Type) != unix.TMPFS_MAGIC {
		t.Fatalf("/dev/shm is not tmpfs on this host (%v), so orker.secrets.dir cannot be proven here", err)
	}
	root, err := os.MkdirTemp("/dev/shm", proof.WorkRootPattern("secrets"))
	must.OK(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	must.OK(t, os.Chmod(root, 0o700))
	return root
}

// bootWithSecrets is bootLogged with orker.secrets.dir set.
func bootWithSecrets(ctx context.Context, t *testing.T, orkerID, workRoot, secretsDir string) (*orker.Activities, *bytes.Buffer) {
	t.Helper()
	store, err := artifacts.NewLocalStore(t.TempDir())
	must.OK(t, err)
	t.Cleanup(func() { _ = store.Close() })
	var logged bytes.Buffer
	activities := orker.NewActivitiesWithOptions(store, orker.Options{
		Runtime: orker.NewDockerRuntime(), OrkerID: orkerID, WorkRoot: workRoot,
		Commits: artifacts.NewMemoryCommitStore(), Refs: artifacts.MemoryRefPredictor{},
		Logger:     slog.New(slog.NewTextHandler(&logged, nil)),
		SecretsDir: secretsDir,
	})
	orker.SetRemovalRetryEvery(activities, time.Hour)
	must.OKf(t, activities.Boot(ctx), "Boot")
	t.Cleanup(activities.Close)
	return activities, &logged
}

// TestIntegration_SecretsStorage_AKilledOrkersSecretLiesOnMemoryAndGoesAtItsBoot:
// the running container reads its secret through the bind from tmpfs, the
// work root never holds it, a SIGKILL leaves it there, and the replacement's
// boot removes it.
func TestIntegration_SecretsStorage_AKilledOrkersSecretLiesOnMemoryAndGoesAtItsBoot(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	root := memorySecretsRoot(t)
	id := proof.OrkerID("secrets-memory-killed")
	workRoot := removalWorkRoot(t, "secrets-memory-killed")
	const secret = "a-value-that-never-touches-a-disk"
	// A tick only while the secret reads back whole: proof the container
	// reads it through its bind, not merely that it started.
	in := secretInput(t, "secrets_killed", secret, "/bin/sh", "-c",
		`while :; do [ "$(cat /orkstack/input/secrets/db)" = "`+secret+`" ] && echo tick; sleep 1; done`)
	container, kill := startHeldOrkerWith(ctx, t, heldOrkerSpec{OrkerID: id, WorkRoot: workRoot, SecretsDir: root}, in)
	awaitTicks(ctx, t, container, 2)

	dir := attemptDirectoryOf(t, workRoot, in.GetRunId())
	if _, err := os.Lstat(filepath.Join(dir, "secrets")); !os.IsNotExist(err) {
		t.Fatalf("the work root holds the attempt's secrets directory: %v", err)
	}
	held := filepath.Join(root, id, filepath.Base(dir))
	requireStagedSecret(t, held, secret)
	if info, err := os.Lstat(held); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("the attempt's secrets directory: %v, %v; want 0700", info, err)
	}

	kill()
	requireStagedSecret(t, held, secret)
	_, logged := bootWithSecrets(ctx, t, id, workRoot, root)
	if _, err := os.Lstat(held); !os.IsNotExist(err) {
		t.Fatalf("the killed attempt's secret survived its replacement's boot: %v\n%s", err, logged)
	}
	if !strings.Contains(logged.String(), "secrets storage") || !strings.Contains(logged.String(), root) {
		t.Errorf("the boot did not say which secrets storage it chose:\n%s", logged)
	}
}

// attemptOutcome is how one Execute ended.
type attemptOutcome struct {
	exit int32
	err  error
}

// runSeeingSecret starts in on activities and returns once its secret has
// been seen whole on memory under <root>/<id>, so a test of what is left
// afterwards cannot pass on an attempt that never put it there. done
// delivers how the attempt ended.
func runSeeingSecret(ctx context.Context, t *testing.T, activities *orker.Activities, in *orkstackv1.ExecuteTaskInput,
	root, id, secret string, logged *bytes.Buffer) <-chan attemptOutcome {
	t.Helper()
	done := make(chan attemptOutcome, 1)
	go func() {
		result, err := activities.Dispatcher().Execute(ctx, in)
		done <- attemptOutcome{result.GetExitCode(), err}
	}()
	for {
		held, _ := filepath.Glob(filepath.Join(root, id, "*", "secrets", "db"))
		if len(held) == 1 {
			if got, err := os.ReadFile(held[0]); err == nil && string(got) == secret {
				return done
			}
		}
		select {
		case o := <-done:
			t.Fatalf("the attempt ended (%v, exit %d) before its secret was seen on memory\n%s", o.err, o.exit, logged)
		case <-ctx.Done():
			t.Fatalf("the secret never lay under %s: %v", root, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// requireNothingLeft holds <root>/<id> to holding nothing but the boot's
// own mark that the directory is this Orker's.
func requireNothingLeft(t *testing.T, root, id, how string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, id))
	must.OK(t, err)
	var left []string
	for _, e := range entries {
		if e.Name() != ".orkstack-identity" {
			left = append(left, e.Name())
		}
	}
	if len(left) != 0 {
		t.Fatalf("%s attempt left %v in secrets storage", how, left)
	}
}

// TestIntegration_SecretsStorage_AnAttemptLeavesNothingHoweverItEnds: while
// a task that reads its secret runs, the secret lies on memory under the
// root; once the attempt ends, whether it succeeded, failed, or was
// cancelled (what a stop does to an attempt past the Orker's stop grace, and
// what Temporal's cancellation does), its directory there went with it.
func TestIntegration_SecretsStorage_AnAttemptLeavesNothingHoweverItEnds(t *testing.T) {
	requireDocker(t)
	for _, c := range []struct {
		name, script string
		cancel       bool
		succeeds     bool
	}{
		// Each runs long enough to be seen running.
		{name: "succeeded", script: `sleep 5 && echo '{}' > /orkstack/output/values.json`, succeeds: true},
		{name: "failed", script: `sleep 5 && exit 1`},
		{name: "cancelled", script: `while :; do sleep 1; done`, cancel: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			root := memorySecretsRoot(t)
			id := proof.OrkerID("secrets-memory-" + c.name)
			workRoot := removalWorkRoot(t, "secrets-memory-"+c.name)
			const secret = "read-once-and-gone"
			in := secretInput(t, taskIDOf("secrets-"+c.name), secret, "/bin/sh", "-c",
				`[ "$(cat /orkstack/input/secrets/db)" = "`+secret+`" ] && `+c.script)
			activities, logged := bootWithSecrets(ctx, t, id, workRoot, root)
			attemptCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := runSeeingSecret(attemptCtx, t, activities, in, root, id, secret, logged)
			if c.cancel {
				stop()
			}
			var o attemptOutcome
			select {
			case o = <-done:
			case <-ctx.Done():
				t.Fatalf("the attempt never ended: %v\n%s", ctx.Err(), logged)
			}
			if ok := o.err == nil && o.exit == 0; ok != c.succeeds {
				t.Fatalf("the attempt ended %v, exit %d; want success %v\n%s", o.err, o.exit, c.succeeds, logged)
			}
			requireNothingLeft(t, root, id, "a "+c.name)
		})
	}
}
