//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/mototest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/natstest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// The first-party source images (images/source-nats, images/source-sqs)
// under `orkctl service test`, each against a real broker: every check of the
// profile passes with a message published to that broker, and a broker object
// the image cannot use is reported by the status, with its reason, and never
// read as healthy. The images are this tree's, pushed under the proof's tag
// (ORK_TEST_IMAGE_TAG) like the activity images.

// sourceImage is the reference of the first-party source image name in the
// local registry, after proving it is there.
func sourceImage(t *testing.T, name string) string {
	t.Helper()
	registry, tag := localcatalog.Registry(), localcatalog.Tag()
	requireRegistry(t, registry)
	req, err := http.NewRequest(http.MethodHead, fmt.Sprintf("http://%s/v2/orkstack/source-%s/manifests/%s", registry, name, tag), nil)
	must.OK(t, err)
	req.Header.Set("Accept", "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, "+
		"application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		infraAbsent(t, "registry %s: %v", registry, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		infraAbsent(t, "%s/orkstack/source-%s:%s is not in the registry (%s): run `make -C images push`", registry, name, tag, resp.Status)
	}
	return fmt.Sprintf("%s/orkstack/source-%s:%s", registry, name, tag)
}

func requireServiceHost(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		infraAbsent(t, "service test runs on Linux only")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		infraAbsent(t, "docker is not on PATH: %v", err)
	}
}

func brokerProofID() string {
	if id := os.Getenv(proof.EnvID); id != "" {
		return id
	}
	return "test-" + strconv.Itoa(os.Getpid())
}

// writeSourceFile writes data under dir and returns its path.
func writeSourceFile(t *testing.T, dir, name, data string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	must.OK(t, os.WriteFile(path, []byte(data), 0o600))
	return path
}

// statusFails asserts the status check failed naming reason, and that no
// message check passed.
func statusFails(t *testing.T, report serviceTestReport, stderr string, code int, reason string) {
	t.Helper()
	if code == 0 || report.OK {
		t.Fatalf("a source whose broker object is unusable passed (exit %d): %+v", code, report.Checks)
	}
	if len(report.Checks) == 0 {
		t.Fatalf("the report names no check (exit %d)\nstderr: %s", code, stderr)
	}
	sawStatus := false
	for _, c := range report.Checks {
		switch c.Name {
		case checkStatus:
			sawStatus = true
			if c.Result != "fail" || !strings.Contains(c.Details, reason) {
				t.Errorf("the status check is %s %q, want a failure naming %s\nstderr: %s", c.Result, c.Details, reason, stderr)
			}
		case checkAccepted, checkReleased:
			if c.Result == "pass" {
				t.Errorf("%s passed for a source that is not healthy", c.Name)
			}
		}
	}
	if !sawStatus {
		t.Errorf("the report has no %s check: %+v\nstderr: %s", checkStatus, report.Checks, stderr)
	}
}

func TestIntegration_SourceImageNATS(t *testing.T) {
	requireServiceHost(t)
	image := sourceImage(t, "nats")
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	n, err := natstest.Start(ctx, root, brokerProofID(), dextest.ProcessOwner())
	if errors.Is(err, natstest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = n.Stop(ctx)
	})
	_, err = n.Box(ctx, "stream", "add", "ORDERS", "--subjects", "orders.>", "--defaults")
	must.OK(t, err)
	orkctlPath := testbin.Path(t, "./cmd/orkctl")
	dir := t.TempDir()

	t.Run("every check against JetStream", func(t *testing.T) {
		with := writeSourceFile(t, dir, "with.yaml", "url: "+n.URL()+"\nstream: ORDERS\nsubject: orders.>\n")
		report, stderr, code := runServiceTest(ctx, t, orkctlPath, root, image,
			"--allow-network", "--with-file", with, "--startup", "60s", "--publish-exec", n.PublishCommand("orders.eu", "hello"))
		assertServiceReport(t, serviceFixture{name: "source-nats"}, report, stderr, code)
		// The image made its durable consumer, with explicit acknowledgement.
		info, err := n.Box(ctx, "consumer", "ls", "ORDERS", "--names")
		must.OK(t, err)
		if !strings.Contains(string(info), "orkstack-") {
			t.Errorf("the stream's consumers are %q, want the image's orkstack-… durable", info)
		}
	})
	t.Run("a stream that does not exist", func(t *testing.T) {
		with := writeSourceFile(t, dir, "missing.yaml", "url: "+n.URL()+"\nstream: NOPE\n")
		report, stderr, code := runServiceTest(ctx, t, orkctlPath, root, image,
			"--allow-network", "--with-file", with, "--startup", "20s")
		statusFails(t, report, stderr, code, "OBJECT_MISSING")
	})
}

// motoSQS calls Moto's SQS query API. Moto routes an unsigned call by its
// Authorization header's service, so the header names sqs; Moto checks no
// signature unless told to.
func motoSQS(ctx context.Context, t *testing.T, endpoint string, form url.Values) string {
	t.Helper()
	form.Set("Version", "2012-11-05")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", strings.NewReader(form.Encode()))
	must.OK(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=x")
	resp, err := http.DefaultClient.Do(req)
	must.OK(t, err)
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Moto SQS %s answered %s: %s", form.Get("Action"), resp.Status, body)
	}
	return string(body)
}

func TestIntegration_SourceImageSQS(t *testing.T) {
	requireServiceHost(t)
	if _, err := exec.LookPath("curl"); err != nil {
		infraAbsent(t, "curl is not on PATH (the publish command sends with it): %v", err)
	}
	image := sourceImage(t, "sqs")
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	m, err := mototest.Start(ctx, root, brokerProofID(), dextest.ProcessOwner())
	if errors.Is(err, mototest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = m.Stop(ctx)
	})
	// The source container reaches Moto on the default bridge; the test
	// process on its loopback port.
	out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", m.ID).Output()
	must.OK(t, err)
	inner := "http://" + strings.TrimSpace(string(out)) + ":5000"
	motoSQS(ctx, t, m.URL(), url.Values{"Action": {"CreateQueue"}, "QueueName": {"orders-dlq"}})
	motoSQS(ctx, t, m.URL(), url.Values{"Action": {"CreateQueue"}, "QueueName": {"orders"},
		"Attribute.1.Name":  {"RedrivePolicy"},
		"Attribute.1.Value": {`{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:orders-dlq","maxReceiveCount":"5"}`}})
	motoSQS(ctx, t, m.URL(), url.Values{"Action": {"CreateQueue"}, "QueueName": {"no-redrive"}})

	orkctlPath := testbin.Path(t, "./cmd/orkctl")
	dir := t.TempDir()
	keyID := writeSourceFile(t, dir, "key-id", "test")
	secret := writeSourceFile(t, dir, "secret", "test")
	creds := []string{"--secret", "aws_access_key_id=" + keyID, "--secret", "aws_secret_access_key=" + secret}
	queue := func(name string) string { return inner + "/123456789012/" + name }

	t.Run("every check against Moto's SQS", func(t *testing.T) {
		with := writeSourceFile(t, dir, "with.yaml", "queue_url: "+queue("orders")+"\nendpoint: "+inner+"\n")
		publish := fmt.Sprintf("curl -sf -X POST %s/ -H 'Authorization: AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=x' "+
			"--data-urlencode Action=SendMessage --data-urlencode QueueUrl=%s --data-urlencode MessageBody=hello --data-urlencode Version=2012-11-05 >/dev/null",
			m.URL(), queue("orders"))
		args := append([]string{"--allow-network", "--with-file", with, "--startup", "60s", "--publish-exec", publish}, creds...)
		report, stderr, code := runServiceTest(ctx, t, orkctlPath, root, image, args...)
		assertServiceReport(t, serviceFixture{name: "source-sqs"}, report, stderr, code)
	})
	t.Run("a queue with no dead-letter queue", func(t *testing.T) {
		with := writeSourceFile(t, dir, "no-redrive.yaml", "queue_url: "+queue("no-redrive")+"\nendpoint: "+inner+"\n")
		args := append([]string{"--allow-network", "--with-file", with, "--startup", "20s"}, creds...)
		report, stderr, code := runServiceTest(ctx, t, orkctlPath, root, image, args...)
		statusFails(t, report, stderr, code, "NO_DEAD_LETTER")
	})
	t.Run("no credential", func(t *testing.T) {
		with := writeSourceFile(t, dir, "no-creds.yaml", "queue_url: "+queue("orders")+"\nendpoint: "+inner+"\n")
		report, stderr, code := runServiceTest(ctx, t, orkctlPath, root, image, "--allow-network", "--with-file", with, "--startup", "20s")
		statusFails(t, report, stderr, code, "CONFIG_INVALID")
	})
}
