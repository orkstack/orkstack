// Command temporal-authz runs a Temporal server whose authorizer knows each
// caller by the API key it presents and allows a caller only the API names
// listed for it, writing every decision as a JSON line. It is how
// TestIntegration_AnOrkerCallsOnlyItsList (cmd/orkctl) proves which Temporal
// calls an Orker makes (docs/DEPLOY.md, "A narrower credential for Orkers").
//
// It is a module of its own: go.temporal.io/server needs an OpenTelemetry log
// API that ork and orker do not link, so its graph is kept apart from the
// binaries' (docscheck's TestBinaries_DoNotLinkTheTemporalServer holds that).
// The server is Temporal's own (temporaltest, sqlite in memory, at the
// version go.mod pins), built with the authorizer and claim mapper a
// self-hosted operator would build into theirs; nothing here stands in for
// Temporal.
//
// Usage:
//
//	temporal-authz -keys keys.json -allow allow.json -calls calls.jsonl
//
// keys.json maps an API key to its subject; allow.json maps a subject to the
// API names it may call. A subject with no entry may call anything; one whose
// entry is an empty list may call nothing. An entry
// that ends in "?signal=session" allows that call only as the Temporal SDK's
// session creation makes it: a Signal whose name is a session id (a UUID),
// never one of OrkStack's own signals, which are named in words. It prints
// "frontend <host:port>" once the server answers, and stops on SIGTERM or
// SIGINT. A caller that presents no key is the server's own and is allowed.
package main

import (
	"context"
	"encoding/json/v2"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/google/uuid"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/temporal"
	"go.temporal.io/server/temporaltest"
	"google.golang.org/protobuf/proto"
)

// Call is one decision, as a line of the calls file.
type Call struct {
	Subject   string `json:"subject"`
	APIName   string `json:"api"`
	Namespace string `json:"namespace"`
	Allowed   bool   `json:"allowed"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "temporal-authz:", err)
		os.Exit(1)
	}
}

func run() error {
	keysPath := flag.String("keys", "", "JSON file mapping an API key to its subject")
	allowPath := flag.String("allow", "", "JSON file mapping a subject to the API names it may call")
	callsPath := flag.String("calls", "", "file to append each decision to, one JSON line each")
	flag.Parse()
	if *keysPath == "" || *callsPath == "" {
		return fmt.Errorf("-keys and -calls are required")
	}
	keys := map[string]string{}
	if err := readJSON(*keysPath, &keys); err != nil {
		return err
	}
	allowed := map[string]map[string]rule{}
	if *allowPath != "" {
		var err error
		if allowed, err = loadAllowed(*allowPath); err != nil {
			return err
		}
	}
	calls, err := os.OpenFile(*callsPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer calls.Close()
	a := &authorizer{allowed: allowed, out: calls}

	ts := temporaltest.NewServer(temporaltest.WithBaseServerOptions(
		temporal.WithClaimMapper(func(*config.Config) authorization.ClaimMapper { return claimMapper(keys) }),
		temporal.WithAuthorizer(a),
	))
	defer ts.Stop()
	fmt.Printf("frontend %s\n", ts.GetFrontendHostPort())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	<-ctx.Done()
	return nil
}

// loadAllowed reads the allow lists. An API name listed twice for one
// subject is refused: the later entry would otherwise widen the earlier
// without a word.
func loadAllowed(path string) (map[string]map[string]rule, error) {
	lists := map[string][]string{}
	if err := readJSON(path, &lists); err != nil {
		return nil, err
	}
	allowed := map[string]map[string]rule{}
	for subject, names := range lists {
		allowed[subject] = map[string]rule{}
		for _, name := range names {
			api, onlySession := strings.CutSuffix(name, sessionSignalOnly)
			if _, twice := allowed[subject][api]; twice {
				return nil, fmt.Errorf("%s: %s lists %s twice", path, subject, api)
			}
			allowed[subject][api] = rule{sessionSignalOnly: onlySession}
		}
	}
	return allowed, nil
}

func readJSON(path string, into any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, into); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// claimMapper knows a caller by the bearer its API key is sent as. An
// unknown key has no subject, and is refused.
type claimMapper map[string]string

func (m claimMapper) GetClaims(info *authorization.AuthInfo) (*authorization.Claims, error) {
	key := strings.TrimSpace(strings.TrimPrefix(info.AuthToken, "Bearer "))
	return &authorization.Claims{Subject: m[key]}, nil
}

// sessionSignalOnly ends an allow-list entry that admits a call only as the
// SDK's session creation makes it.
const sessionSignalOnly = "?signal=session"

// rule is one allowed API name, and whether it is admitted only as a
// session's creation signal.
type rule struct{ sessionSignalOnly bool }

// sessionSignalMaxInput bounds a session creation Signal's input. The SDK's
// is a few hundred bytes (the pin's channel and its host); the bound keeps a
// stolen pin host's credential from growing any run's history by much a
// Signal. It does not stop many small ones: that residue is a pin host's
// (docs/DEPLOY.md, "A narrower credential for Orkers").
const sessionSignalMaxInput = 16 << 10

// admits reports whether r lets request through. A session-only rule admits
// a Signal named exactly as the SDK names a session, uuid.NewString's
// canonical lower-case form, with a small input; uuid.Parse alone would also
// take a urn, braces, bare hex and any two characters around a UUID.
func (r rule) admits(request any) bool {
	if !r.sessionSignalOnly {
		return true
	}
	signal, ok := request.(*workflowservice.SignalWorkflowExecutionRequest)
	if !ok {
		return false
	}
	name := signal.GetSignalName()
	id, err := uuid.Parse(name)
	if err != nil || name != id.String() {
		return false
	}
	return proto.Size(signal.GetInput()) <= sessionSignalMaxInput
}

type authorizer struct {
	allowed map[string]map[string]rule
	mu      sync.Mutex
	out     io.Writer
}

// Authorize allows the server's own calls (no claims: it presents no key),
// refuses a caller with no subject, and allows a subject what it is listed
// for, everything when it has no list. Each decision about a caller that
// presented a key is written out.
func (a *authorizer) Authorize(_ context.Context, caller *authorization.Claims, target *authorization.CallTarget) (authorization.Result, error) {
	if caller == nil {
		return authorization.Result{Decision: authorization.DecisionAllow}, nil
	}
	allow := caller.Subject != ""
	if list, listed := a.allowed[caller.Subject]; allow && listed {
		r, ok := list[target.APIName]
		allow = ok && r.admits(target.Request)
	}
	a.mu.Lock()
	line, err := json.Marshal(Call{Subject: caller.Subject, APIName: target.APIName, Namespace: target.Namespace, Allowed: allow})
	if err == nil {
		_, err = a.out.Write(append(line, '\n'))
	}
	a.mu.Unlock()
	if err != nil {
		// A decision that cannot be recorded is refused: the test reads the
		// record, and an unrecorded allow would pass a call it never saw.
		return authorization.Result{Decision: authorization.DecisionDeny, Reason: "the call could not be recorded"}, nil
	}
	if !allow {
		return authorization.Result{Decision: authorization.DecisionDeny, Reason: "not on the list for " + caller.Subject}, nil
	}
	return authorization.Result{Decision: authorization.DecisionAllow}, nil
}
