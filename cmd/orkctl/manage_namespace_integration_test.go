//go:build integration

package main

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AnEngineThatDoesNotManageTheNamespace boots engines with
// temporal.manage_namespace false against the proof's Temporal:
//
//   - on a namespace the cluster does not have, the engine refuses to start,
//     naming the namespace and the setting, and creates nothing;
//   - on one the cluster has, with the 72h retention a test namespace is
//     registered with, it starts, takes its maximum from that retention less
//     the 24h buffer (48h), and `orkctl admin retention set` refuses a
//     maximum the cluster could not hold, naming both numbers and no cluster
//     command, while `admin retention get` carries no warning.
func TestIntegration_AnEngineThatDoesNotManageTheNamespace(t *testing.T) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	queue, err := task.QueueForPool(privateTaskPool(), "")
	must.OKf(t, err, "map test pool")
	ork := testbin.Path(t, "./cmd/ork")

	// The bucket is this test's own. An engine that has the retention policy
	// stored adopts it and never derives one from the cluster's retention, so
	// in the process's shared bucket (which every engine another test boots
	// writes its policy to) the 48h below is only true of whichever engine
	// boots first.
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, cfg)
	bucket := s3bucket.Name("orkctl", os.Getpid(), time.Now().UnixNano())
	raw, err := s3bucket.Client(ctx, cfg)
	must.OK(t, err)
	_, err = raw.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	must.OKf(t, err, "create bucket %s", bucket)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("kept bucket %s for the post-mortem", bucket)
			return
		}
		if err := s3bucket.Remove(context.Background(), raw, bucket); err != nil {
			t.Logf("remove bucket %s: %v", bucket, err)
		}
	})
	t.Setenv("ORK_S3_BUCKET", bucket)

	t.Run("a missing namespace refuses the boot", func(t *testing.T) {
		missing := privateTemporalNamespace()
		engine := launch(ctx, t, "ork-unmanaged-missing", ork,
			append(engineEnv(t, listenaddr.Loopback, address, missing, queue), "ORK_TEMPORAL_MANAGE_NAMESPACE=false")...)
		select {
		case <-engine.exited:
		case <-time.After(2 * time.Minute):
			t.Fatal("the engine did not refuse to start on a namespace the cluster does not have")
		}
		for _, part := range []string{missing, "temporal.manage_namespace"} {
			if !strings.Contains(engine.log.String(), part) {
				t.Errorf("the refusal does not name %q:\n%s", part, engine.log.String())
			}
		}
	})

	t.Run("an existing namespace boots on its retention", func(t *testing.T) {
		namespace := privateTemporalNamespace()
		dialIsolatedNamespace(ctx, t, address, namespace)
		engine := launch(ctx, t, "ork-unmanaged", ork,
			append(engineEnv(t, listenaddr.Loopback, address, namespace, queue), "ORK_TEMPORAL_MANAGE_NAMESPACE=false")...)
		addr := engine.api(ctx, t)
		cli := func(args ...string) (string, string, int) {
			return runBinary(ctx, t, testbin.Path(t, "./cmd/orkctl"), repoRoot(t), append(args, "--server", "http://"+addr)...)
		}
		waitForEngine(t, engine.exited, cli)

		stdout, stderr, code := cli("admin", "retention", "get")
		if code != 0 {
			t.Fatalf("admin retention get: exit %d: %s", code, stderr)
		}
		if !strings.Contains(stdout, "48h") || strings.Contains(stdout, "WARNING") {
			t.Fatalf("admin retention get:\n%s\nwant a 48h maximum and no warning", stdout)
		}
		_, stderr, code = cli("admin", "retention", "set", "96h", "--yes")
		if code == 0 {
			t.Fatal("a maximum the cluster's 72h retention cannot hold was stored")
		}
		for _, part := range []string{"failed_precondition", "72h", "120h"} {
			if !strings.Contains(stderr, part) {
				t.Errorf("the refusal does not name %q: %s", part, stderr)
			}
		}
		if strings.Contains(stderr, "temporal operator") {
			t.Errorf("the refusal names a cluster command to a client: %s", stderr)
		}
	})
}
