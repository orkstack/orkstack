package servicehost

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// providerLimits stands in for the provider profile's limits, which are
// that profile's own value: servicehost writes them as they are.
type providerLimits struct {
	StopSeconds        int   `json:"stopSeconds"`
	OperationSeconds   int   `json:"operationSeconds"`
	MaxFiles           int   `json:"maxFiles"`
	MaxFileBytes       int64 `json:"maxFileBytes"`
	MaxResultBytes     int   `json:"maxResultBytes"`
	MaxStateBytes      int64 `json:"maxStateBytes"`
	MaxLifetimeSeconds int64 `json:"maxLifetimeSeconds"`
}

func testOperation() Operation {
	return Operation{
		Contracts: []int32{1}, Profiles: []int32{1}, Profile: ProfileProvider,
		Deployment: "prod-eu", Namespace: "payments", State: true,
		Limits: providerLimits{StopSeconds: 10, OperationSeconds: 30, MaxFiles: 16, MaxFileBytes: 1 << 20,
			MaxResultBytes: 16 << 10, MaxStateBytes: 1 << 20, MaxLifetimeSeconds: 3600},
		Provider: &ContextProvider{Name: "gcp", Audience: "//iam.googleapis.com/x",
			Attempt: ContextAttempt{RunID: "ork-01jc", Task: "upload", Attempt: 2}, Session: ContextSession{Operation: 3}},
	}
}

// TestOperationContext_TheProviderProfilesExample: one operation's
// service.json is the document provider-contract.md §5.1 shows: no
// instance (D3), one lane, the state path, the provider block.
func TestOperationContext_TheProviderProfilesExample(t *testing.T) {
	ctx, err := BuildOperationContext(testOperation())
	if err != nil {
		t.Fatal(err)
	}
	got, err := stablejson.Marshal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"schemaVersion":1,"contract":1,"profile":{"name":"provider","version":1},"deployment":"prod-eu","namespace":"payments",` +
		`"lanes":1,"limits":{"stopSeconds":10,"operationSeconds":30,"maxFiles":16,"maxFileBytes":1048576,"maxResultBytes":16384,` +
		`"maxStateBytes":1048576,"maxLifetimeSeconds":3600},` +
		`"paths":{"config":"/orkstack/input/config.json","ask":"/orkstack/service/ask","answer":"/orkstack/service/answer","state":"/orkstack/service/state"},` +
		`"provider":{"name":"gcp","audience":"//iam.googleapis.com/x","attempt":{"runId":"ork-01jc","task":"upload","item":null,"attempt":2},` +
		`"session":{"operation":3}}}`
	if string(got) != want {
		t.Fatalf("service.json\n%s\nwant\n%s", got, want)
	}

	op := testOperation()
	item, retry := 4, 2
	op.Provider.Attempt.Item, op.Provider.Session.RetryOf = &item, retry
	ctx, err = BuildOperationContext(op)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = stablejson.Marshal(ctx)
	if !strings.Contains(string(got), `"item":4`) || !strings.Contains(string(got), `"session":{"operation":3,"retryOf":2}`) {
		t.Fatalf("a fan-out item and a repeat are named: %s", got)
	}

	op = testOperation()
	op.State = false
	ctx, err = BuildOperationContext(op)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = stablejson.Marshal(ctx)
	if strings.Contains(string(got), `"state"`) {
		t.Fatalf("a profile without the state mount names none: %s", got)
	}
}

func TestOperationContext_Refusals(t *testing.T) {
	var nilLimits *providerLimits
	cases := map[string]struct {
		edit func(*Operation)
		want string
	}{
		"no common contract":     {func(o *Operation) { o.Contracts = []int32{9} }, "SERVICE_CONTRACT_UNSUPPORTED: the image implements contract"},
		"no common profile":      {func(o *Operation) { o.Profiles = []int32{9} }, "SERVICE_PROFILE_UNSUPPORTED: the image implements provider"},
		"no profile name":        {func(o *Operation) { o.Profile = "" }, `SERVICE_PROFILE_UNSUPPORTED: "" is not a per-operation profile`},
		"a standing profile":     {func(o *Operation) { o.Profile = "event-source" }, `SERVICE_PROFILE_UNSUPPORTED: "event-source" is not a per-operation profile`},
		"no deployment":          {func(o *Operation) { o.Deployment = "" }, "names its deployment"},
		"no namespace":           {func(o *Operation) { o.Namespace = "" }, "serves one namespace"},
		"no limits":              {func(o *Operation) { o.Limits = nil }, "carries its profile's limits"},
		"typed-nil limits":       {func(o *Operation) { o.Limits = nilLimits }, "carries its profile's limits"},
		"no provider block":      {func(o *Operation) { o.Provider = nil }, "carries its provider block"},
		"no provider name":       {func(o *Operation) { o.Provider.Name = "" }, "names the provider and its audience"},
		"no audience":            {func(o *Operation) { o.Provider.Audience = "" }, "names the provider and its audience"},
		"no run":                 {func(o *Operation) { o.Provider.Attempt.RunID = "" }, "names the attempt's run and task"},
		"no task":                {func(o *Operation) { o.Provider.Attempt.Task = "" }, "names the attempt's run and task"},
		"negative item":          {func(o *Operation) { i := -1; o.Provider.Attempt.Item = &i }, "fan-out item -1"},
		"operation 0":            {func(o *Operation) { o.Provider.Session.Operation = 0 }, "session operation 0"},
		"repeat of a later op":   {func(o *Operation) { o.Provider.Session.RetryOf = 3 }, "retryOf 3 names no earlier operation"},
		"repeat of operation -1": {func(o *Operation) { o.Provider.Session.RetryOf = -1 }, "retryOf -1 names no earlier operation"},
		"attempt 0":              {func(o *Operation) { o.Provider.Attempt.Attempt = 0 }, "attempt number 0"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			op := testOperation()
			c.edit(&op)
			_, err := BuildOperationContext(op)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v; want one naming %q", err, c.want)
			}
		})
	}
}

// TestMeaning_PerOperation is 14 §6.4's per-operation column: an answer
// and exit 0 is the normal end; the owner, not this table, decides any
// retry, so none is marked retried.
func TestMeaning_PerOperation(t *testing.T) {
	cases := []struct {
		name   string
		exit   Exit
		reason string
	}{
		{"answered, exit 0", Exit{Code: 0, Answered: true}, ""},
		{"exit 0, no answer", Exit{Code: 0}, "SERVICE_EXITED"},
		{"answered, exit 3", Exit{Code: 3, Answered: true}, "SERVICE_FAILED"},
		{"exit 3, no answer", Exit{Code: 3}, "SERVICE_FAILED"},
		{"stopped after a hang", Exit{Code: 143, AskedToStop: true}, ""},
		{"killed for memory", Exit{Code: 137, OOMKilled: true}, "SERVICE_OOM_KILLED"},
		{"stopped by its runtime", Exit{Code: 137, StoppedByRuntime: true}, "CONTAINER_STOPPED_BY_RUNTIME"},
		{"root, no answer", Exit{Code: 1, ImageUserRoot: true}, "SERVICE_RUNS_AS_ROOT"},
		{"root, answered", Exit{Code: 0, ImageUserRoot: true, Answered: true}, ""},
		{"root, answered, exit 3", Exit{Code: 3, ImageUserRoot: true, Answered: true}, "SERVICE_FAILED"},
		{"answered, then stopped after a hang", Exit{Code: 143, AskedToStop: true, Answered: true}, ""},
		{"answered, then killed for memory", Exit{Code: 137, OOMKilled: true, Answered: true}, "SERVICE_OOM_KILLED"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			x := c.exit
			x.PerOperation = true
			e := Meaning(x)
			if e.Reason != c.reason || e.Retried {
				t.Fatalf("Meaning = %+v; want reason %q, not retried", e, c.reason)
			}
			if e.Detail == "" {
				t.Fatal("no sentence")
			}
		})
	}
}
