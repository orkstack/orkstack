package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
)

// scriptedFleet is the CLI fixture's engine.OrkerFleet: the facts a cluster
// and its Orkers would report, stated, plus a script of successive answers
// for one Orker so a drain can be driven through its states.
type scriptedFleet struct {
	mu        sync.Mutex
	presence  []engine.OrkerPresence
	described map[string]*orkstackv1.DescribeOrkerResult
	failures  map[string]error
	// script, when set for an id, is consumed one entry per describe; the
	// last entry repeats. A nil entry means "nothing polls this id".
	script map[string][]*orkstackv1.DescribeOrkerResult

	observed []string // ObserveOrker ids and "*" for ObserveOrkers
	cordons  []*orkstackv1.CordonOrkerInput
}

func (f *scriptedFleet) current(id string) *orkstackv1.DescribeOrkerResult {
	if steps := f.script[id]; len(steps) > 0 {
		step := steps[0]
		if len(steps) > 1 {
			f.script[id] = steps[1:]
		}
		return step
	}
	return f.described[id]
}

func (f *scriptedFleet) ObserveOrkers(context.Context) ([]engine.OrkerPresence, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observed = append(f.observed, "*")
	return f.presence, nil
}

func (f *scriptedFleet) ObserveOrker(_ context.Context, id string) (engine.OrkerPresence, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observed = append(f.observed, id)
	if steps, ok := f.script[id]; ok && len(steps) > 0 && steps[0] == nil {
		if len(steps) > 1 {
			f.script[id] = steps[1:]
		}
		return engine.OrkerPresence{}, false, nil
	}
	for _, p := range f.presence {
		if p.Identity == id {
			return p, true, nil
		}
	}
	return engine.OrkerPresence{}, false, nil
}

func (f *scriptedFleet) DescribeOrkerByID(_ context.Context, id string) (*orkstackv1.DescribeOrkerResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failures[id]; err != nil {
		return nil, err
	}
	return proto.Clone(f.current(id)).(*orkstackv1.DescribeOrkerResult), nil
}

func (f *scriptedFleet) CordonOrker(_ context.Context, id string, in *orkstackv1.CordonOrkerInput) (*orkstackv1.DescribeOrkerResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cordons = append(f.cordons, in)
	out := proto.Clone(f.described[id]).(*orkstackv1.DescribeOrkerResult)
	// As the Orker does: the operator's cordon is cleared, a store outage or a
	// profile's cause is not.
	out.Cordoned, out.CordonReason, out.CordonedAt = in.GetCordoned() || out.GetStoreOutage() != nil ||
		len(out.GetProfileCordons()) > 0, "", nil
	if in.GetCordoned() {
		out.CordonReason = in.GetReason()
		out.CordonedAt = timestamppb.New(cordonedAt)
	}
	f.described[id] = out
	return proto.Clone(out).(*orkstackv1.DescribeOrkerResult), nil
}

var (
	fleetSeen  = time.Date(2026, 9, 22, 9, 14, 2, 0, time.UTC)
	cordonedAt = time.Date(2026, 9, 22, 8, 52, 10, 0, time.UTC)
	pinExpires = time.Date(2026, 9, 22, 11, 26, 40, 0, time.UTC)
)

func newScriptedFleet() *scriptedFleet {
	return &scriptedFleet{
		presence: []engine.OrkerPresence{
			{Identity: "orker-7f3a", LastSeen: fleetSeen},
			{Identity: "orker-91c0", LastSeen: fleetSeen.Add(2 * time.Second)},
			{Identity: "orker-b45e", LastSeen: fleetSeen.Add(-time.Second)},
			{Identity: "orker-c001", LastSeen: fleetSeen.Add(-4 * time.Second)},
		},
		described: map[string]*orkstackv1.DescribeOrkerResult{
			"orker-7f3a": {OrkerId: "orker-7f3a", Pool: "build", BuildId: "2026.08.16-a1b2", RunningTasks: 2, OpenPins: 1,
				EngineAttestor: "kubernetes", PrincipalId: "service:cluster:system:serviceaccount:build:orker#7f3a",
				MaxConcurrentPins: 2, Cordoned: true, CordonReason: "CVE-2026-1234 runtime patch",
				CordonedAt: timestamppb.New(cordonedAt),
				Pins: []*orkstackv1.OpenPin{{RunId: "ork-20260922-1", Pin: "build",
					Since: timestamppb.New(cordonedAt.Add(-time.Hour)), ExpiresAt: timestamppb.New(pinExpires)}}},
			"orker-91c0": {OrkerId: "orker-91c0", Pool: "build", BuildId: "2026.08.16-a1b2", MaxConcurrentPins: 2,
				EngineAttestor: "none", PrincipalId: "serviceaccount:orker-91c0",
				Capacity: &orkstackv1.ResourceQuantity{Cpu: 16, MemoryBytes: 64 << 30},
				Reserved: &orkstackv1.ResourceQuantity{Cpu: 2.5, MemoryBytes: 5 << 29}},
			"orker-b45e": {OrkerId: "orker-b45e", Pool: "build", BuildId: "2026.08.09-9f8e", RunningTasks: 3},
		},
		failures: map[string]error{"orker-c001": errors.New("describe orker: context deadline exceeded")},
		script:   map[string][]*orkstackv1.DescribeOrkerResult{},
	}
}

// newOrkerFixture is a fixture whose engine reads fleet, on a clock fixed
// at fleetSeen plus three seconds, so a list's "as of" line is stable.
func newOrkerFixture(t *testing.T, fleet *scriptedFleet) *fixture {
	t.Helper()
	return newFixtureWith(t, func(cfg *api.Config) {
		cfg.Fleet = fleet
		cfg.Now = func() time.Time { return fleetSeen.Add(3 * time.Second) }
	})
}

// fakeDrainClock advances only when the drain loop sleeps, so a four-hour
// drain runs in milliseconds and its timestamps are stable.
type fakeDrainClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeDrainClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeDrainClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return nil
}

func useFakeDrainClock(t *testing.T, start time.Time, interval time.Duration) *fakeDrainClock {
	t.Helper()
	clock := &fakeDrainClock{now: start}
	prevClock, prevInterval := drainClock, drainInterval
	drainClock, drainInterval = clock, interval
	t.Cleanup(func() { drainClock, drainInterval = prevClock, prevInterval })
	return clock
}

func orkerRequests(f *fixture) []string {
	var out []string
	for _, path := range f.requests() {
		if strings.Contains(path, "Orker") {
			out = append(out, path[strings.LastIndex(path, "/")+1:])
		}
	}
	return out
}

func TestOrkerList_Golden(t *testing.T) {
	fleet := newScriptedFleet()
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "list").requireExit(t, exitOK)
	requireGolden(t, "orker-list.golden", out.stdout)

	jsonOut := f.run("orker", "list", "--json").requireExit(t, exitOK)
	requireGolden(t, "orker-list.json.golden", jsonOut.stdout)
	var decoded map[string]any
	if err := json.Unmarshal([]byte(jsonOut.stdout), &decoded); err != nil || decoded["orkers"] == nil {
		t.Fatalf("--json is not the raw ListOrkersResponse: %v\n%s", err, jsonOut.stdout)
	}

	before := len(orkerRequests(f))
	f.run("orker", "list", "--filter", "pool=gpu").requireExit(t, exitOK)
	if got := orkerRequests(f)[before:]; len(got) != 1 || got[0] != "ListOrkers" {
		t.Fatalf("--filter pool=gpu sent %v; want one ListOrkers", got)
	}
	var sent orkstackv1.ListOrkersRequest
	if !f.lastRequest("/orkstack.v1.ActivityService/ListOrkers", &sent) || len(sent.GetFilters()) != 1 ||
		sent.GetFilters()[0].GetField() != "pool" || sent.GetFilters()[0].GetOp() != orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS ||
		strings.Join(sent.GetFilters()[0].GetValues(), ",") != "gpu" {
		t.Fatalf("--filter pool=gpu sent %v; want the one pool equals filter", &sent)
	}

	empty := newOrkerFixture(t, &scriptedFleet{script: map[string][]*orkstackv1.DescribeOrkerResult{}})
	if got := empty.run("orker", "list").requireExit(t, exitOK).stdout; got != "No orkers are polling.\n" {
		t.Fatalf("empty fleet = %q", got)
	}
}

func TestOrkerGet_Golden(t *testing.T) {
	f := newOrkerFixture(t, newScriptedFleet())
	out := f.run("orker", "get", "orker-7f3a").requireExit(t, exitOK)
	requireGolden(t, "orker-get.golden", out.stdout)
}

func TestOrkerGet_UnknownIDExits1(t *testing.T) {
	f := newOrkerFixture(t, newScriptedFleet())
	out := f.run("orker", "get", "orker-gone").requireExit(t, exitError)
	if !strings.Contains(out.stderr, `no Orker "orker-gone" is polling; orkctl orker list shows who is`) {
		t.Fatalf("stderr = %q", out.stderr)
	}
}

func TestOrkerCordon_RequiresReasonBeforeAnyRequest(t *testing.T) {
	f := newOrkerFixture(t, newScriptedFleet())
	f.run("orker", "cordon", "orker-91c0").requireExit(t, exitError)
	f.run("orker", "cordon", "orker-91c0", "--reason", "   ").requireExit(t, exitError)
	if got := f.requests(); len(got) != 0 {
		t.Fatalf("a refused cordon still reached the server: %v", got)
	}
}

func TestOrkerCordon_Golden(t *testing.T) {
	fleet := newScriptedFleet()
	fleet.described["orker-91c0"].RunningTasks = 2
	fleet.described["orker-91c0"].OpenPins = 1
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "cordon", "orker-91c0", "--reason", "CVE-2026-1234 runtime patch").requireExit(t, exitOK)
	requireGolden(t, "orker-cordon.golden", out.stdout)
	if len(fleet.cordons) != 1 || !fleet.cordons[0].GetCordoned() || fleet.cordons[0].GetReason() != "CVE-2026-1234 runtime patch" {
		t.Fatalf("delivered %v", fleet.cordons)
	}
	notFound := f.run("orker", "cordon", "orker-typo", "--reason", "x").requireExit(t, exitError)
	if !strings.Contains(notFound.stderr, "not_found") || !strings.Contains(notFound.stderr, "orker-typo") {
		t.Fatalf("NotFound printed %q", notFound.stderr)
	}
}

func TestOrkerUncordon_Golden(t *testing.T) {
	fleet := newScriptedFleet()
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "uncordon", "orker-7f3a").requireExit(t, exitOK)
	requireGolden(t, "orker-uncordon.golden", out.stdout)
	jsonOut := f.run("orker", "uncordon", "orker-7f3a", "--json").requireExit(t, exitOK)
	if !strings.Contains(jsonOut.stdout, `"orker": {`) {
		t.Fatalf("--json = %s; want {\"orker\":{…}}", jsonOut.stdout)
	}
}

// drainStep is one answer of the drained Orker.
func drainStep(tasks, pins int32, cordoned bool) *orkstackv1.DescribeOrkerResult {
	out := &orkstackv1.DescribeOrkerResult{OrkerId: "orker-7f3a", Pool: "build", MaxConcurrentPins: 2,
		RunningTasks: tasks, OpenPins: pins, Cordoned: cordoned}
	if cordoned {
		out.CordonReason = defaultDrainReason
		out.CordonedAt = timestamppb.New(cordonedAt)
	}
	for i := int32(0); i < pins; i++ {
		out.Pins = append(out.Pins, &orkstackv1.OpenPin{RunId: "ork-20260922-1", Pin: "build",
			Since: timestamppb.New(cordonedAt), ExpiresAt: timestamppb.New(pinExpires)})
	}
	return out
}

// drainFleet is a fleet whose orker-7f3a starts uncordoned with (2,1) and
// then answers the given script.
func drainFleet(steps ...*orkstackv1.DescribeOrkerResult) *scriptedFleet {
	fleet := newScriptedFleet()
	fleet.described["orker-7f3a"] = drainStep(2, 1, false)
	fleet.script["orker-7f3a"] = append([]*orkstackv1.DescribeOrkerResult{drainStep(2, 1, false)}, steps...)
	return fleet
}

var drainStart = time.Date(2026, 9, 22, 9, 15, 40, 0, time.UTC)

func TestOrkerDrain_WatchTranscript_Golden(t *testing.T) {
	useFakeDrainClock(t, drainStart, 47*time.Minute)
	fleet := drainFleet(drainStep(2, 1, true), drainStep(0, 1, true), drainStep(0, 1, true), drainStep(0, 0, true))
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "drain", "orker-7f3a", "--timeout", "4h", "--watch").requireExit(t, exitOK)
	requireGolden(t, "orker-drain-watch.golden", out.stdout)
	if len(fleet.cordons) != 1 || fleet.cordons[0].GetReason() != defaultDrainReason {
		t.Fatalf("drain cordoned with %v; want the default reason once", fleet.cordons)
	}
}

func TestOrkerDrain_TimesOutExit4NamingWhatRemains(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	f := newOrkerFixture(t, drainFleet(drainStep(0, 1, true)))
	out := f.run("orker", "drain", "orker-7f3a", "--timeout", "12s").requireExit(t, exitDrainTimedOut)
	requireGolden(t, "orker-drain-timeout.golden", out.stdout)
	for _, want := range []string{"is NOT drained after 12s: 0 tasks, 1 pin still running",
		`pin "build" of run ork-20260922-1`, "stopping the process now fails that run with PIN_HOST_LOST."} {
		if !strings.Contains(out.stdout, want) {
			t.Fatalf("timeout output lacks %q:\n%s", want, out.stdout)
		}
	}
}

// timeoutRecorder captures the Connect-Timeout-Ms header each ListOrkers
// request carried, which is the deadline the CLI gave it.
func TestOrkerDrain_TimeoutFlagIsTheDrainBound(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	f := newOrkerFixture(t, drainFleet(drainStep(0, 1, true)))
	f.run("orker", "drain", "orker-7f3a", "--timeout", "1s").requireExit(t, exitDrainTimedOut)
	headers := f.timeoutHeaders()
	if len(headers) == 0 {
		t.Fatal("no request recorded a deadline")
	}
	for _, h := range headers {
		if h == "" || h == "1000" || len(h) < 5 {
			t.Fatalf("a drain request carried Connect-Timeout-Ms=%q; want the %s poll timeout, not --timeout 1s (all: %v)",
				h, drainPollTimeout, headers)
		}
	}
}

func TestOrkerDrain_KeepsAnExistingReasonUnlessGiven(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	fleet := newScriptedFleet()
	fleet.described["orker-7f3a"] = drainStep(0, 0, true)
	fleet.described["orker-7f3a"].CordonReason = "already set"
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "drain", "orker-7f3a").requireExit(t, exitOK)
	if len(fleet.cordons) != 0 || !strings.Contains(out.stdout, `"already set"`) {
		t.Fatalf("a pre-cordoned drain sent %v and printed %q", fleet.cordons, out.stdout)
	}
	f.run("orker", "drain", "orker-7f3a", "--reason", "new reason").requireExit(t, exitOK)
	if len(fleet.cordons) != 1 || fleet.cordons[0].GetReason() != "new reason" {
		t.Fatalf("drain --reason sent %v; want one cordon with it", fleet.cordons)
	}
}

func TestOrkerDrain_StopsWhenTheOrkerIsNoLongerCordoned(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	f := newOrkerFixture(t, drainFleet(drainStep(1, 0, true), drainStep(1, 0, false)))
	out := f.run("orker", "drain", "orker-7f3a").requireExit(t, exitError)
	if !strings.Contains(out.stderr, "is no longer cordoned: it restarted or was uncordoned") {
		t.Fatalf("stderr = %q", out.stderr)
	}
}

func TestOrkerDrain_StopsAfterTheUnreachableGrace(t *testing.T) {
	clock := useFakeDrainClock(t, drainStart, 5*time.Second)
	f := newOrkerFixture(t, drainFleet(drainStep(1, 0, true), nil))
	out := f.run("orker", "drain", "orker-7f3a").requireExit(t, exitError)
	if !strings.Contains(out.stderr, "stopped answering") || strings.Contains(out.stdout, "drained") {
		t.Fatalf("stdout=%q stderr=%q", out.stdout, out.stderr)
	}
	if elapsed := clock.Now().Sub(drainStart); elapsed < drainUnreachableGrace {
		t.Fatalf("gave up after %s; want at least the %s grace", elapsed, drainUnreachableGrace)
	}
}

func TestOrkerDrain_JSONPrintsTheFinalResponseOnEveryExitPath(t *testing.T) {
	cases := map[string]struct {
		fleet *scriptedFleet
		args  []string
		code  int
	}{
		"drained":     {drainFleet(drainStep(0, 0, true)), nil, exitOK},
		"timed out":   {drainFleet(drainStep(0, 1, true)), []string{"--timeout", "6s"}, exitDrainTimedOut},
		"uncordoned":  {drainFleet(drainStep(0, 1, false)), nil, exitError},
		"unreachable": {drainFleet(drainStep(0, 1, true), nil), nil, exitError},
		"never polled": {func() *scriptedFleet {
			f := newScriptedFleet()
			f.script["orker-x"] = []*orkstackv1.DescribeOrkerResult{nil}
			return f
		}(), nil, exitError},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			useFakeDrainClock(t, drainStart, 5*time.Second)
			id := "orker-7f3a"
			if name == "never polled" {
				id = "orker-x"
			}
			f := newOrkerFixture(t, tc.fleet)
			out := f.run(append([]string{"orker", "drain", id, "--json"}, tc.args...)...).requireExit(t, tc.code)
			var decoded map[string]any
			if err := json.Unmarshal([]byte(out.stdout), &decoded); err != nil {
				t.Fatalf("stdout is not one JSON document: %v\n%s", err, out.stdout)
			}
		})
	}
}

func TestOrkerCommands_IgnoreNamespace(t *testing.T) {
	plain := newScriptedFleet()
	fp := newOrkerFixture(t, plain)
	a := fp.run("orker", "list").requireExit(t, exitOK)
	scoped := newScriptedFleet()
	fs := newOrkerFixture(t, scoped)
	b := fs.run("orker", "list", "-n", "payments").requireExit(t, exitOK)
	if a.stdout != b.stdout || strings.Join(plain.observed, ",") != strings.Join(scoped.observed, ",") ||
		strings.Join(orkerRequests(fp), ",") != strings.Join(orkerRequests(fs), ",") {
		t.Fatalf("-n payments changed the command:\n%s\n---\n%s", a.stdout, b.stdout)
	}
}

// storeOutageFleet is one Orker per cordon cause, and one holding both.
func storeOutageFleet() *scriptedFleet {
	outage := func() *orkstackv1.StoreOutage {
		return &orkstackv1.StoreOutage{
			Reason: "object storage unreachable: the last check failed; this Orker's log has the error",
			Since:  timestamppb.New(cordonedAt.Add(time.Minute)),
		}
	}
	return &scriptedFleet{
		presence: []engine.OrkerPresence{
			{Identity: "orker-both", LastSeen: fleetSeen},
			{Identity: "orker-op", LastSeen: fleetSeen},
			{Identity: "orker-out", LastSeen: fleetSeen},
		},
		described: map[string]*orkstackv1.DescribeOrkerResult{
			"orker-both": {OrkerId: "orker-both", Pool: "build", Cordoned: true, CordonReason: "patching",
				CordonedAt: timestamppb.New(cordonedAt), StoreOutage: outage()},
			"orker-op": {OrkerId: "orker-op", Pool: "build", Cordoned: true, CordonReason: "patching",
				CordonedAt: timestamppb.New(cordonedAt)},
			"orker-out": {OrkerId: "orker-out", Pool: "build", Cordoned: true, StoreOutage: outage()},
		},
		failures: map[string]error{},
		script:   map[string][]*orkstackv1.DescribeOrkerResult{},
	}
}

func TestOrkerList_ShowsAStoreOutageApartFromAnOperatorsCordon(t *testing.T) {
	f := newOrkerFixture(t, storeOutageFleet())
	out := f.run("orker", "list").requireExit(t, exitOK)
	requireGolden(t, "orker-list-store-outage.golden", out.stdout)
}

func TestOrkerGet_SaysWhichCauseHolds(t *testing.T) {
	f := newOrkerFixture(t, storeOutageFleet())
	requireGolden(t, "orker-get-store-outage.golden", f.run("orker", "get", "orker-out").requireExit(t, exitOK).stdout)
	both := f.run("orker", "get", "orker-both").requireExit(t, exitOK).stdout
	for _, want := range []string{`"patching"`, "store outage", "object storage unreachable", "by itself once object storage answers"} {
		if !strings.Contains(both, want) {
			t.Errorf("orker get with both causes lacks %q:\n%s", want, both)
		}
	}
	plain := f.run("orker", "get", "orker-op").requireExit(t, exitOK).stdout
	if strings.Contains(plain, "store outage") || strings.Contains(plain, "object storage") {
		t.Errorf("an operator's cordon alone speaks of an outage:\n%s", plain)
	}
}

func TestOrkerList_JSONCarriesTheStoreOutage(t *testing.T) {
	f := newOrkerFixture(t, storeOutageFleet())
	out := f.run("orker", "list", "--json").requireExit(t, exitOK)
	var got struct {
		Orkers []struct {
			OrkerID      string `json:"orkerId"`
			Cordoned     bool   `json:"cordoned"`
			CordonReason string `json:"cordonReason"`
			StoreOutage  *struct {
				Reason string `json:"reason"`
				Since  string `json:"since"`
			} `json:"storeOutage"`
		} `json:"orkers"`
	}
	if err := json.Unmarshal([]byte(out.stdout), &got); err != nil {
		t.Fatalf("%v\n%s", err, out.stdout)
	}
	byID := map[string]int{}
	for i, row := range got.Orkers {
		byID[row.OrkerID] = i
	}
	outage := got.Orkers[byID["orker-out"]]
	if !outage.Cordoned || outage.CordonReason != "" || outage.StoreOutage == nil ||
		!strings.HasPrefix(outage.StoreOutage.Reason, "object storage unreachable") || outage.StoreOutage.Since == "" {
		t.Fatalf("store outage row = %+v", outage)
	}
	if operator := got.Orkers[byID["orker-op"]]; operator.StoreOutage != nil || operator.CordonReason != "patching" {
		t.Fatalf("operator row = %+v", operator)
	}
}

func TestOrkerUncordon_SaysAStoreOutageStillHolds(t *testing.T) {
	fleet := storeOutageFleet()
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "uncordon", "orker-both").requireExit(t, exitOK).stdout
	if strings.Contains(out, "accepting work again") || !strings.Contains(out, "resumes by itself once object storage answers") {
		t.Fatalf("uncordon during an outage said:\n%s", out)
	}
}

// A drain of an Orker only an outage holds sets the operator's cordon, so a
// recovery in the middle of the drain cannot put it back to work.
func TestOrkerDrain_SetsAnOperatorsCordonOverAStoreOutage(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	fleet := storeOutageFleet()
	f := newOrkerFixture(t, fleet)
	out := f.run("orker", "drain", "orker-out").requireExit(t, exitOK)
	if len(fleet.cordons) != 1 || !fleet.cordons[0].GetCordoned() || fleet.cordons[0].GetReason() != defaultDrainReason {
		t.Fatalf("drain delivered %v, want the operator's cordon with its default reason", fleet.cordons)
	}
	if !strings.Contains(out.stdout, "is drained") {
		t.Fatalf("stdout = %q", out.stdout)
	}
}

// An operator's uncordon in the middle of a drain ends it even while an outage
// still holds: the outage ends by itself, and the Orker then takes work with
// the drain having called it safe to stop.
func TestOrkerDrain_StopsWhenOnlyAStoreOutageIsLeft(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	outageOnly := drainStep(1, 0, true)
	outageOnly.CordonReason, outageOnly.CordonedAt = "", nil
	outageOnly.StoreOutage = &orkstackv1.StoreOutage{Reason: "object storage unreachable", Since: timestamppb.New(cordonedAt)}
	f := newOrkerFixture(t, drainFleet(drainStep(1, 0, true), outageOnly))
	out := f.run("orker", "drain", "orker-7f3a").requireExit(t, exitError)
	if strings.Contains(out.stdout, "is drained") || !strings.Contains(out.stderr, "was uncordoned by an operator") {
		t.Fatalf("stdout=%q stderr=%q", out.stdout, out.stderr)
	}
}

// A stopping Orker reads as stopping, not as an operator's cordon, whether or
// not an operator's cordon holds beside it, and the list says what it does.
func TestOrkerState_StoppingIsItsOwnState(t *testing.T) {
	since := time.Date(2026, 11, 14, 9, 0, 0, 0, time.UTC)
	stopping := &orkstackv1.Orker{OrkerId: "orker-a", Cordoned: true, RunningTasks: 2, Stopping: &orkstackv1.OrkerStopping{
		Since: timestamppb.New(since), GraceEndsAt: timestamppb.New(since.Add(time.Hour))}}
	operatorToo := &orkstackv1.Orker{OrkerId: "orker-b", Cordoned: true, CordonReason: "cve", Stopping: &orkstackv1.OrkerStopping{}}
	if got := orkerState(stopping); got != "stopping" {
		t.Fatalf("orkerState(stopping) = %q", got)
	}
	if operatorCordoned(stopping) {
		t.Fatal("a stopping Orker read as an operator's cordon")
	}
	if got := orkerState(operatorToo); got != "stopping (cordoned by an operator)" {
		t.Fatalf("orkerState(stopping and operator) = %q", got)
	}
	var out strings.Builder
	if err := renderOrkerList(&out, []*orkstackv1.Orker{stopping}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "1 orker stopping: it takes no new work and finishes what it already runs, then exits:") ||
		!strings.Contains(out.String(), "orker-a: 2, since 2026-11-14T09:00:00Z, grace ends 2026-11-14T10:00:00Z") {
		t.Fatalf("list = %q; want the stopping footer naming orker-a, its tasks and its grace", out.String())
	}
	if strings.Contains(out.String(), "accepting no new work:\n  orker-a") {
		t.Fatalf("list = %q; a stopping Orker is listed as an operator's cordon", out.String())
	}
	var get strings.Builder
	if err := renderOrker(&get, stopping); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"stopping since  2026-11-14T09:00:00Z", "grace ends      2026-11-14T10:00:00Z"} {
		if !strings.Contains(get.String(), want) {
			t.Fatalf("get = %q; want a line %q", get.String(), want)
		}
	}
}

// metadataFleet is one Orker whose boot metadata probe found an endpoint that
// answered and one it could not tell about, one that found nothing, and one
// that ran no probe.
func metadataFleet() *scriptedFleet {
	probe := func(addr string, o orkstackv1.MetadataProbeOutcome, detail string) *orkstackv1.MetadataProbe {
		return &orkstackv1.MetadataProbe{Address: addr, Outcome: o, Detail: detail}
	}
	return &scriptedFleet{
		presence: []engine.OrkerPresence{
			{Identity: "orker-exposed", LastSeen: fleetSeen},
			{Identity: "orker-clean", LastSeen: fleetSeen},
			{Identity: "orker-off", LastSeen: fleetSeen},
		},
		described: map[string]*orkstackv1.DescribeOrkerResult{
			"orker-exposed": {OrkerId: "orker-exposed", Pool: "build", MetadataProbes: []*orkstackv1.MetadataProbe{
				probe("169.254.169.254", orkstackv1.MetadataProbeOutcome_METADATA_PROBE_OUTCOME_ANSWERED, "HTTP 200 to PUT /latest/api/token"),
				probe("168.63.129.16", orkstackv1.MetadataProbeOutcome_METADATA_PROBE_OUTCOME_NO_ANSWER, ""),
				probe("metadata.google.internal", orkstackv1.MetadataProbeOutcome_METADATA_PROBE_OUTCOME_PROBE_FAILED,
					"a request of the probe's container never reported"),
			}},
			"orker-clean": {OrkerId: "orker-clean", Pool: "build", MetadataProbes: []*orkstackv1.MetadataProbe{
				probe("169.254.169.254", orkstackv1.MetadataProbeOutcome_METADATA_PROBE_OUTCOME_NO_ANSWER, ""),
			}},
			"orker-off": {OrkerId: "orker-off", Pool: "build"},
		},
		failures: map[string]error{},
		script:   map[string][]*orkstackv1.DescribeOrkerResult{},
	}
}

// TestOrkerList_NamesWhereATaskCouldReachTheHostsIdentity: the list names
// every Orker whose probe found an endpoint that answered or could not tell,
// with those addresses only; one that found nothing, or ran none, is not named.
func TestOrkerList_NamesWhereATaskCouldReachTheHostsIdentity(t *testing.T) {
	f := newOrkerFixture(t, metadataFleet())
	requireGolden(t, "orker-list-metadata.golden", f.run("orker", "list").requireExit(t, exitOK).stdout)
}

// TestOrkerGet_ShowsEachMetadataAddress: get shows every address's outcome,
// a clean one included.
func TestOrkerGet_ShowsEachMetadataAddress(t *testing.T) {
	f := newOrkerFixture(t, metadataFleet())
	requireGolden(t, "orker-get-metadata.golden", f.run("orker", "get", "orker-exposed").requireExit(t, exitOK).stdout)
	if off := f.run("orker", "get", "orker-off").requireExit(t, exitOK).stdout; strings.Contains(off, "metadata") {
		t.Errorf("an Orker that ran no probe speaks of one:\n%s", off)
	}
}

// withInstances is a drain step of a source host that runs n event-source
// instances.
func withInstances(step *orkstackv1.DescribeOrkerResult, n int32) *orkstackv1.DescribeOrkerResult {
	step.ServiceHost = &orkstackv1.ServiceHost{Fit: true, MaxInstances: 4, Instances: n}
	return step
}

// A drain ends only once the Orker hosts no event-source instance either:
// an instance never ends by itself, and the cordon the drain set moves it.
func TestOrkerDrain_WaitsForEventSourceInstances(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	f := newOrkerFixture(t, drainFleet(withInstances(drainStep(0, 0, true), 2), withInstances(drainStep(0, 0, true), 1),
		withInstances(drainStep(0, 0, true), 0)))
	out := f.run("orker", "drain", "orker-7f3a", "--watch").requireExit(t, exitOK)
	for _, want := range []string{"0 tasks, 0 pins, 2 event-source instances", "0 tasks, 0 pins, 1 event-source instance\n",
		"orker-7f3a is drained; it is safe to stop this process."} {
		if !strings.Contains(out.stdout, want) {
			t.Fatalf("drain output lacks %q:\n%s", want, out.stdout)
		}
	}

	f = newOrkerFixture(t, drainFleet(withInstances(drainStep(0, 0, true), 1)))
	out = f.run("orker", "drain", "orker-7f3a", "--timeout", "12s").requireExit(t, exitDrainTimedOut)
	for _, want := range []string{"is NOT drained after 12s: 0 tasks, 0 pins, 1 event-source instance still running",
		"stopping the process now moves 1 event-source instance to another source host of its pool, where one has room."} {
		if !strings.Contains(out.stdout, want) {
			t.Fatalf("timeout output lacks %q:\n%s", want, out.stdout)
		}
	}
}
