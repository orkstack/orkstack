package orker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/types"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestDescribeOrker_SaysHowEachProviderLastAnswered: each provider carries
// how this Orker's last call to it ended, by its code and never its
// message, and none before any call; an aws provider carries its session
// tag setting, and no other type does.
func TestDescribeOrker_SaysHowEachProviderLastAnswered(t *testing.T) {
	store, err := artifacts.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	set, err := provider.ParseWith([]byte("providers:\n  zulu:\n    type: vault\n    address: https://vault.internal:8200\n    audience: v\n"+
		"  aws:\n    type: aws\n    region: eu-west-1\n    session_tags: true\n    transitive_tags: [ork_namespace]\n  quiet:\n    type: aws\n    region: eu-west-1\n    session_tags: false\n"), types.All())
	if err != nil {
		t.Fatal(err)
	}
	a := NewActivitiesWithOptions(store, Options{Runtime: &reapRecorder{}, WorkRoot: t.TempDir()})
	d := a.Dispatcher()
	d.SetProviders(set, 1, time.Second)
	d.providerCalled("aws", nil)
	d.providerCalled("zulu", &provider.Error{Class: provider.Unavailable, Op: "login", Code: "Timeout"})
	d.providerCalled("zulu", &provider.Error{Class: provider.Refused, Op: "read", Code: "403", Err: errors.New("secret/data/payments: permission denied")})
	got, err := a.DescribeOrker(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]int{}
	for i, p := range got.GetProviders() {
		byName[p.GetName()] = i
	}
	aws, zulu, quiet := got.GetProviders()[byName["aws"]], got.GetProviders()[byName["zulu"]], got.GetProviders()[byName["quiet"]]
	if r := aws.GetLastResult(); r == nil || !r.GetOk() || r.GetCode() != "" || r.GetAt() == nil {
		t.Fatalf("aws's last result = %v, want ok", r)
	}
	if r := zulu.GetLastResult(); r == nil || r.GetOk() || r.GetCode() != "403" {
		t.Fatalf("zulu's last result = %v, want the later call's 403", r)
	}
	if quiet.GetLastResult() != nil {
		t.Fatalf("a provider never called has a last result: %v", quiet.GetLastResult())
	}
	tags := aws.GetAwsSessionTags()
	if !tags.GetEnabled() || !slices.Equal(tags.GetKeys(), artifacts.SessionTagKeys) || !slices.Equal(tags.GetTransitive(), []string{"ork_namespace"}) {
		t.Fatalf("aws's session tags = %v", tags)
	}
	if q := quiet.GetAwsSessionTags(); q == nil || q.GetEnabled() || len(q.GetKeys()) != 0 {
		t.Fatalf("an aws provider with session_tags false says %v", q)
	}
	if zulu.GetAwsSessionTags() != nil {
		t.Fatalf("a vault provider says session tags %v", zulu.GetAwsSessionTags())
	}
}

// TestProviderCalled_KeepsOnlyACodeOfItsShape: a code that could carry a
// path or a message is kept as its class, and calls from many attempts at
// once while the Orker is described race nothing.
func TestProviderCalled_KeepsOnlyACodeOfItsShape(t *testing.T) {
	store, err := artifacts.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	set, err := provider.ParseWith([]byte("providers:\n  zulu:\n    type: vault\n    address: https://vault.internal:8200\n    audience: v\n"), types.All())
	if err != nil {
		t.Fatal(err)
	}
	a := NewActivitiesWithOptions(store, Options{Runtime: &reapRecorder{}, WorkRoot: t.TempDir()})
	d := a.Dispatcher()
	d.SetProviders(set, 1, time.Second)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			d.providerCalled("zulu", &provider.Error{Class: provider.Refused, Op: "read", Code: "secret/data/payments denied"})
			_, _ = a.DescribeOrker(context.Background())
		})
	}
	wg.Wait()
	got, err := a.DescribeOrker(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if code := got.GetProviders()[0].GetLastResult().GetCode(); code != "refused" {
		t.Fatalf("a code that holds a path is kept as %q, want its class", code)
	}
}

// TestDescribeOrker_AVaultProviderSaysItsWriteMounts: a vault provider
// carries the mounts whose credentials are issued by a write, by mount, with
// their kind; one with none carries none, and no other type carries any.
func TestDescribeOrker_AVaultProviderSaysItsWriteMounts(t *testing.T) {
	store, err := artifacts.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	set, err := provider.ParseWith([]byte("providers:\n  zulu:\n    type: vault\n    address: https://vault.internal:8200\n    audience: v\n"+
		"    write_mounts:\n      ssh-prod: ssh\n      certs: pki\n"+
		"  plain:\n    type: vault\n    address: https://vault.internal:8200\n    audience: v\n"+
		"  aws:\n    type: aws\n    region: eu-west-1\n"), types.All())
	if err != nil {
		t.Fatal(err)
	}
	a := NewActivitiesWithOptions(store, Options{Runtime: &reapRecorder{}, WorkRoot: t.TempDir()})
	a.Dispatcher().SetProviders(set, 1, time.Second)
	got, err := a.DescribeOrker(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	mounts := map[string][]string{}
	for _, p := range got.GetProviders() {
		for _, m := range p.GetVaultWriteMounts() {
			mounts[p.GetName()] = append(mounts[p.GetName()], m.GetMount()+"="+m.GetKind())
		}
	}
	if !slices.Equal(mounts["zulu"], []string{"certs=pki", "ssh-prod=ssh"}) || len(mounts["plain"]) != 0 || len(mounts["aws"]) != 0 {
		t.Fatalf("write mounts = %v; want zulu's two by mount and none elsewhere", mounts)
	}
}
