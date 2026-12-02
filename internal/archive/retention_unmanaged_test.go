package archive

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// With temporal.manage_namespace false the engine never writes the cluster's
// retention: it reads it, and refuses what it could not hold.

func unmanaged(cluster *fakeCluster, store *fakePolicyStore) *RetentionController {
	return NewRetentionController(store, cluster, "ork-main", 24*time.Hour, testLogger()).Unmanaged()
}

func storedMax(d time.Duration) *fakePolicyStore {
	return &fakePolicyStore{policy: &orkstackv1.RetentionPolicy{MaxRunRetention: durationpb.New(d)}}
}

// A retention that holds what the engine needs passes, and nothing is set.
func TestRetentionController_UnmanagedReconcileReadsAndSetsNothing(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 120 * time.Hour
	must.OKf(t, unmanaged(cluster, storedMax(72*time.Hour)).Reconcile(context.Background(), 72*time.Hour), "Reconcile")
	if len(cluster.setRetentionCalls) != 0 {
		t.Fatalf("set the retention %v, want no call", cluster.setRetentionCalls)
	}
}

// A retention shorter than the maximum plus the margin is refused, naming the
// retention found and the one needed, and nothing is set.
func TestRetentionController_UnmanagedReconcileShortNamesBothNumbers(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 48 * time.Hour
	err := unmanaged(cluster, storedMax(72*time.Hour)).Reconcile(context.Background(), 72*time.Hour)
	var short *RetentionShortError
	if !errors.As(err, &short) {
		t.Fatalf("Reconcile = %v, want a *RetentionShortError", err)
	}
	if short.Current != 48*time.Hour || short.Want != 96*time.Hour {
		t.Fatalf("error carries %s and %s, want 48h and 96h", short.Current, short.Want)
	}
	for _, part := range []string{"48h", "96h", "temporal.manage_namespace"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q does not name %q", err, part)
		}
	}
	if len(cluster.setRetentionCalls) != 0 {
		t.Fatalf("set the retention %v, want no call", cluster.setRetentionCalls)
	}
}

// A key's life longer than the maximum is what the retention must hold.
func TestRetentionController_UnmanagedReconcileHoldsTheKeyLife(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 96 * time.Hour
	ctrl := unmanaged(cluster, storedMax(72*time.Hour)).WithKeyLife(100 * time.Hour)
	var short *RetentionShortError
	if err := ctrl.Reconcile(context.Background(), 72*time.Hour); !errors.As(err, &short) || short.Want != 124*time.Hour {
		t.Fatalf("Reconcile = %v, want a *RetentionShortError wanting 124h", err)
	}
}

// A first boot derives the maximum from the retention it finds, less the
// margin, and asks nothing of the cluster but that read.
func TestRetentionController_UnmanagedFirstBootDerivesWithoutAProbe(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 96 * time.Hour
	store := &fakePolicyStore{}
	policy, err := unmanaged(cluster, store).Ensure(context.Background())
	must.OKf(t, err, "Ensure")
	if got := policy.GetMaxRunRetention().AsDuration(); got != 72*time.Hour {
		t.Fatalf("maximum = %s, want 72h", got)
	}
	if len(cluster.setRetentionCalls) != 0 {
		t.Fatalf("set the retention %v, want no call", cluster.setRetentionCalls)
	}
}

// A first boot on a retention that holds no maximum at all is refused.
func TestRetentionController_UnmanagedFirstBootOnAShortRetentionRefuses(t *testing.T) {
	for _, retention := range []time.Duration{0, 24 * time.Hour, 30 * time.Hour} {
		cluster := newFakeCluster()
		cluster.retention = retention
		ctrl := unmanaged(cluster, &fakePolicyStore{}).WithKeyLife(24*time.Hour + 5*time.Minute)
		_, err := ctrl.Ensure(context.Background())
		var short *RetentionShortError
		if !errors.As(err, &short) {
			t.Fatalf("retention %s: Ensure = %v, want a *RetentionShortError", retention, err)
		}
	}
}

// A later boot whose stored maximum the cluster no longer holds is refused.
func TestRetentionController_UnmanagedBootRefusesARetentionLoweredSince(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 48 * time.Hour
	_, err := unmanaged(cluster, storedMax(72*time.Hour)).Ensure(context.Background())
	var short *RetentionShortError
	if !errors.As(err, &short) {
		t.Fatalf("Ensure = %v, want a *RetentionShortError", err)
	}
}

// Raising the maximum past what the cluster holds is refused before anything
// is stored; within it, it is stored and nothing is set.
func TestRetentionController_UnmanagedSetMax(t *testing.T) {
	cluster := newFakeCluster()
	cluster.retention = 96 * time.Hour
	store := storedMax(48 * time.Hour)
	ctrl := unmanaged(cluster, store)

	_, err := ctrl.SetMax(context.Background(), 100*time.Hour)
	var short *RetentionShortError
	if !errors.As(err, &short) || short.Current != 96*time.Hour || short.Want != 124*time.Hour {
		t.Fatalf("SetMax(100h) = %v, want a *RetentionShortError of 96h and 124h", err)
	}
	if got := store.policy.GetMaxRunRetention().AsDuration(); got != 48*time.Hour {
		t.Fatalf("stored %s after a refusal, want 48h unchanged", got)
	}

	_, err = ctrl.SetMax(context.Background(), 72*time.Hour)
	must.OKf(t, err, "SetMax(72h)")
	if got := store.policy.GetMaxRunRetention().AsDuration(); got != 72*time.Hour {
		t.Fatalf("stored %s, want 72h", got)
	}
	_, err = ctrl.SetMax(context.Background(), 24*time.Hour)
	must.OKf(t, err, "SetMax(24h)")
	if len(cluster.setRetentionCalls) != 0 {
		t.Fatalf("set the retention %v, want no call", cluster.setRetentionCalls)
	}
}

// Where the cluster's retention can be lowered by someone else, the sweep that
// checks it must run more often than the margin it protects.
func TestCheckUnmanagedInterval(t *testing.T) {
	for _, tc := range []struct {
		interval, buffer time.Duration
		ok               bool
	}{
		{interval: time.Hour, buffer: 24 * time.Hour, ok: true},
		{interval: 0, buffer: 24 * time.Hour, ok: true},
		{interval: 24 * time.Hour, buffer: 24 * time.Hour, ok: true},
		{interval: 25 * time.Hour, buffer: 24 * time.Hour},
		{interval: 0, buffer: 30 * time.Minute},
	} {
		err := CheckUnmanagedInterval(CleanupConfig{Interval: tc.interval, RetentionBuffer: tc.buffer})
		if tc.ok != (err == nil) {
			t.Errorf("interval %s, buffer %s: err = %v, want ok=%v", tc.interval, tc.buffer, err, tc.ok)
		}
		if err != nil && (!strings.Contains(err.Error(), "engine.cleanup.interval") || !strings.Contains(err.Error(), "temporal.manage_namespace")) {
			t.Errorf("error %q does not name both settings", err)
		}
	}
}

// What a client reads names the two numbers and the setting, and no Temporal
// object (AGENTS.md §7): the cluster command is the boot log's, through Hint.
func TestRetentionShortError_ClientWordsNameNoTemporalObject(t *testing.T) {
	err := &RetentionShortError{Namespace: "ork-main", Current: 48 * time.Hour, Want: 96 * time.Hour}
	for _, banned := range []string{"temporal namespace", "temporal operator", "ork-main"} {
		if strings.Contains(err.Error(), banned) {
			t.Errorf("Error() %q names %q", err.Error(), banned)
		}
	}
	for _, part := range []string{"48h", "96h", "temporal.manage_namespace"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("Error() %q does not name %q", err.Error(), part)
		}
	}
	if !strings.Contains(err.Hint(), "temporal operator namespace update --namespace ork-main --retention 96h") {
		t.Errorf("Hint() %q does not give the command", err.Hint())
	}
	zero := &RetentionShortError{Namespace: "ork-main", Want: 96 * time.Hour}
	if !strings.Contains(zero.Error(), "reported no retention") {
		t.Errorf("a cluster reporting none: %q", zero.Error())
	}
}
