// Command spirerun starts and stops SPIRE for the development stack
// (scripts/stack.sh, make up) through internal/testsupport/spiretest, so the
// stack runs the images and configuration the attestation tests do: the
// server, an agent attested by a join token, and spiffe-helper, which keeps
// the stack's Orker's JWT-SVID and the trust domain's JWT bundle in files.
//
//	spirerun start -dir DIR -workload /orker/main/orker-0 -audience AUD
//	spirerun stop ID...
//
// start prints one JSON object: the three container ids, the SPIFFE ID, the
// issuer and the two files. The containers keep running after it exits; stop
// stops them by id. An image the daemon lacks and cannot pull exits 77.
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/spiretest"
)

// exitMissing is a missing prerequisite, as the proofs say it.
const exitMissing = 77

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "spirerun:", err)
		if errors.Is(err, spiretest.ErrNoImage) {
			os.Exit(exitMissing)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: spirerun start or stop")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	switch args[0] {
	case "start":
		return start(ctx, args[1:])
	case "stop":
		if len(args) < 2 {
			return errors.New("usage: spirerun stop ID [ID ...]")
		}
		return stop(ctx, args[1:])
	}
	return fmt.Errorf("unknown command %q: start or stop", args[0])
}

func start(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("start", flag.ContinueOnError)
	dir := fs.String("dir", "", "the directory that keeps SPIRE's configuration, the agent's socket and the helper's files")
	workload := fs.String("workload", "", "the path of the SPIFFE ID the helper is issued, under the trust domain")
	audience := fs.String("audience", "", "the one audience of the JWT-SVID the helper keeps")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || *workload == "" || *audience == "" {
		return errors.New("start needs -dir, -workload and -audience")
	}
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	root, err := dextest.RepoRoot(wd)
	if err != nil {
		return err
	}
	var launched *spiretest.SPIRE
	s, err := spiretest.Launch(ctx, spiretest.Options{Root: root, Audience: *audience, WorkloadPath: *workload}, *dir,
		func(s *spiretest.SPIRE) { launched = s })
	if err != nil {
		// What did start is stopped: the stack records no id of a failed start.
		if launched != nil {
			stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err = errors.Join(err, launched.Stop(stopCtx))
		}
		return err
	}
	return json.MarshalWrite(os.Stdout, map[string]string{
		"server": s.ServerID, "agent": s.AgentID, "helper": s.HelperID,
		"spiffe_id": s.SPIFFEID, "issuer": s.Issuer, "trust_domain": s.TrustDomain,
		"svid_file": s.SVIDPath, "bundle_file": s.BundlePath,
	})
}

// stop stops each container by id; one already gone is not an error, since
// they run with --rm.
func stop(ctx context.Context, ids []string) error {
	var errs []error
	for _, id := range ids {
		out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "2", id).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			errs = append(errs, fmt.Errorf("docker stop %s: %v: %s", id, err, strings.TrimSpace(string(out))))
		}
	}
	return errors.Join(errs...)
}
