package orker

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// TestSourceHostSettings_HostTwoByDefault: an Orker that sets nothing hosts
// DefaultSourceHostMaxInstances (2) instances where it has an engine to call;
// one with no engine keeps booting and hosts none, saying why. An explicit
// value without an engine is still refused, because its operator asked for
// hosting (docs/DEPLOY.md §1).
func TestSourceHostSettings_HostTwoByDefault(t *testing.T) {
	env := func(kv map[string]string) func(string) string { return func(k string) string { return kv[k] } }
	if DefaultSourceHostMaxInstances != 2 {
		t.Fatalf("DefaultSourceHostMaxInstances = %d, want 2", DefaultSourceHostMaxInstances)
	}
	s, err := SourceHostSettingsFromEnv(env(nil), "https://ork.example:8080")
	if err != nil || !s.HostsSources() || s.MaxInstances != 2 || !s.Defaulted || s.NotHosting != "" {
		t.Fatalf("unset, with an engine: %+v, %v; want 2 instances", s, err)
	}
	s, err = SourceHostSettingsFromEnv(env(nil), "")
	if err != nil {
		t.Fatalf("unset, with no engine, refused the boot: %v", err)
	}
	if s.HostsSources() || !strings.Contains(s.NotHosting, EngineURLVar) || !strings.Contains(s.NotHosting, SourceHostMaxInstancesVar) {
		t.Fatalf("unset, with no engine: %+v; want none hosted, saying %s and %s", s, EngineURLVar, SourceHostMaxInstancesVar)
	}
	s, err = SourceHostSettingsFromEnv(env(map[string]string{SourceHostMaxInstancesVar: "0"}), "https://ork.example:8080")
	if err != nil || s.HostsSources() || s.Defaulted || s.NotHosting != "" {
		t.Fatalf("an explicit 0: %+v, %v; want none hosted and nothing to say", s, err)
	}
	if _, err := SourceHostSettingsFromEnv(env(map[string]string{SourceHostMaxInstancesVar: "2"}), ""); err == nil ||
		!strings.Contains(err.Error(), EngineURLVar) {
		t.Fatalf("an explicit 2 with no engine: %v; want a refusal naming %s", err, EngineURLVar)
	}
}

// TestSourceHostSettings_FitDefault: a defaulted source host whose largest
// instance does not fit beside the per-task cap within the declared capacity
// hosts none and says why, where an explicit one is left for Boot to refuse
// as before. One that fits, or an Orker that declares no capacity, keeps its
// instances.
func TestSourceHostSettings_FitDefault(t *testing.T) {
	policy := DefaultSecurityPolicy() // a cap of 8 cpu, 16Gi
	defaulted := SourceHostSettings{MaxInstances: 2, MaxRequestCPU: "500m", MaxRequestMemory: "256Mi", EngineURL: "https://ork:8080", Defaulted: true}
	tight := defaulted.FitDefault(policy, "8", "16Gi")
	if tight.HostsSources() || !strings.Contains(tight.NotHosting, CapacityCPUVar) || !strings.Contains(tight.NotHosting, SourceHostMaxInstancesVar+"=0") {
		t.Fatalf("a defaulted host in a capacity the cap fills: %+v; want none hosted, naming %s and %s=0", tight, CapacityCPUVar, SourceHostMaxInstancesVar)
	}
	if roomy := defaulted.FitDefault(policy, "16", "64Gi"); roomy.MaxInstances != 2 || roomy.NotHosting != "" {
		t.Fatalf("a defaulted host with room: %+v", roomy)
	}
	if plain := defaulted.FitDefault(policy, "", ""); plain.MaxInstances != 2 || plain.NotHosting != "" {
		t.Fatalf("a defaulted host declaring no capacity: %+v", plain)
	}
	explicit := defaulted
	explicit.Defaulted = false
	if got := explicit.FitDefault(policy, "8", "16Gi"); got.MaxInstances != 2 || got.NotHosting != "" {
		t.Fatalf("an explicit host is left for Boot to refuse: %+v", got)
	}
	// A capacity that cannot be read is Boot's to refuse, not a reason here.
	if got := defaulted.FitDefault(policy, "lots", ""); got.MaxInstances != 2 {
		t.Fatalf("an unreadable capacity: %+v", got)
	}
}

// TestSourceHostSettings_LogNotHosting: a defaulted Orker that hosts none says
// why once at boot; one that hosts, or was told 0, says nothing.
func TestSourceHostSettings_LogNotHosting(t *testing.T) {
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, nil))
	SourceHostSettings{NotHosting: "no engine (" + EngineURLVar + ")"}.LogNotHosting(logger)
	if out := logged.String(); !strings.Contains(out, "hosts no event source") || !strings.Contains(out, EngineURLVar) {
		t.Fatalf("the boot log: %s", out)
	}
	logged.Reset()
	SourceHostSettings{MaxInstances: 2}.LogNotHosting(logger)
	SourceHostSettings{}.LogNotHosting(logger)
	if logged.Len() != 0 {
		t.Fatalf("said something with nothing to say: %s", logged.String())
	}
}

// TestSourceHostSettings_FitDefaultAgreesWithBoot: whatever FitDefault keeps,
// the capacity ledger Boot builds from the same settings accepts, so the
// default never turns into a refusal; and what it drops, that ledger would
// have refused. The cap is 8 cpu and 16Gi, an instance 500m and 256Mi.
func TestSourceHostSettings_FitDefaultAgreesWithBoot(t *testing.T) {
	policy := DefaultSecurityPolicy()
	defaulted := SourceHostSettings{MaxInstances: 2, MaxRequestCPU: "500m", MaxRequestMemory: "256Mi", EngineURL: "https://ork:8080", Defaulted: true}
	for _, tc := range []struct {
		cpu, memory string
		hosts       bool
	}{
		{"", "", true},
		{"8", "64Gi", false},        // cpu: the cap fills it
		{"16", "16Gi", false},       // memory: the cap fills it
		{"8500m", "16640Mi", true},  // exactly the cap and one instance
		{"8499m", "16640Mi", false}, // a millicore short
		{"8500m", "16639Mi", false}, // a mebibyte short
		{"16", "", true},            // cpu only
		{"", "17Gi", true},          // memory only
	} {
		got := defaulted.FitDefault(policy, tc.cpu, tc.memory)
		if got.HostsSources() != tc.hosts || (got.NotHosting == "") != tc.hosts {
			t.Errorf("capacity %q/%q: hosts %d, saying %q; want hosting %v", tc.cpu, tc.memory, got.MaxInstances, got.NotHosting, tc.hosts)
		}
		_, err := newCapacityFor(policy, Options{CapacityCPU: tc.cpu, CapacityMemory: tc.memory, TaskQueue: "t", SourceQueue: "s", SourceHost: got}, DefaultMaxConcurrent)
		if err != nil {
			t.Errorf("capacity %q/%q: Boot's ledger refuses what FitDefault kept: %v", tc.cpu, tc.memory, err)
		}
		if !tc.hosts {
			if _, err := newCapacityFor(policy, Options{CapacityCPU: tc.cpu, CapacityMemory: tc.memory, TaskQueue: "t", SourceQueue: "s", SourceHost: defaulted}, DefaultMaxConcurrent); err == nil {
				t.Errorf("capacity %q/%q: FitDefault dropped a host Boot's ledger accepts", tc.cpu, tc.memory)
			}
		}
	}
}
