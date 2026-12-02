package api_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
)

// providerFleet is a fleet of two pools: build (three Orkers, one of them
// declaring vault differently and lacking certs) and gpu (one Orker), with
// one Orker that does not answer.
func providerFleet() *stubFleet {
	aws := &orkstackv1.ProviderInfo{Name: "aws", Type: "aws"}
	certs := &orkstackv1.ProviderInfo{Name: "certs", Type: "image", ImageDigest: "sha256:aa", Contracts: []int32{1}}
	return &stubFleet{
		presence: []engine.OrkerPresence{
			{Identity: "orker-b1", LastSeen: fleetSeen},
			{Identity: "orker-b2", LastSeen: fleetSeen},
			{Identity: "orker-b3", LastSeen: fleetSeen},
			{Identity: "orker-g1", LastSeen: fleetSeen},
			{Identity: "orker-zz", LastSeen: fleetSeen},
		},
		described: map[string]*orkstackv1.DescribeOrkerResult{
			"orker-b1": {OrkerId: "orker-b1", Pool: "build", Providers: []*orkstackv1.ProviderInfo{aws, certs}},
			"orker-b2": {OrkerId: "orker-b2", Pool: "build", Providers: []*orkstackv1.ProviderInfo{aws, certs}},
			"orker-b3": {OrkerId: "orker-b3", Pool: "build", Providers: []*orkstackv1.ProviderInfo{
				aws, {Name: "certs", Type: "image", ImageDigest: "sha256:bb", Contracts: []int32{1}}}},
			"orker-g1": {OrkerId: "orker-g1", Pool: "gpu", Providers: []*orkstackv1.ProviderInfo{aws}},
		},
		failures: map[string]error{"orker-zz": errors.New("describe orker: context deadline exceeded")},
	}
}

func listProviders(t *testing.T, svc *api.Service, pool string) *orkstackv1.ListProvidersResponse {
	t.Helper()
	resp, err := svc.ListProviders(context.Background(), connect.NewRequest(&orkstackv1.ListProvidersRequest{Pool: pool}))
	if err != nil {
		t.Fatalf("ListProviders(%q): %v", pool, err)
	}
	return resp.Msg
}

func declared(pool *orkstackv1.PoolProviders, name string) *orkstackv1.DeclaredProvider {
	for _, p := range pool.GetProviders() {
		if p.GetName() == name {
			return p
		}
	}
	return nil
}

func orkerIDsOf(p *orkstackv1.DeclaredProvider) []string {
	var ids []string
	for _, o := range p.GetOrkers() {
		ids = append(ids, o.GetOrkerId())
	}
	return ids
}

// TestListProviders_GroupsEachPoolsDeclarations: each pool lists every
// provider any of its Orkers declares, with each Orker as it declares it; a
// provider every answering Orker declares alike does not differ, one an
// Orker declares otherwise does, and an Orker that did not answer is listed
// apart and makes nothing differ.
func TestListProviders_GroupsEachPoolsDeclarations(t *testing.T) {
	svc := api.NewService(api.Config{Fleet: providerFleet()})
	got := listProviders(t, svc, "")
	if len(got.GetPools()) != 2 || got.GetPools()[0].GetPool() != "build" || got.GetPools()[1].GetPool() != "gpu" {
		t.Fatalf("pools = %v, want build then gpu", got.GetPools())
	}
	build, gpu := got.GetPools()[0], got.GetPools()[1]

	if names := []string{build.GetProviders()[0].GetName(), build.GetProviders()[1].GetName()}; len(build.GetProviders()) != 2 || names[0] != "aws" || names[1] != "certs" {
		t.Fatalf("build's providers = %v, want aws then certs", build.GetProviders())
	}
	aws := declared(build, "aws")
	if aws.GetDiffers() || aws.GetType() != "aws" || len(aws.GetOrkers()) != 3 {
		t.Fatalf("build's aws = %v, want all three Orkers alike", aws)
	}
	if ids := orkerIDsOf(aws); ids[0] != "orker-b1" || ids[1] != "orker-b2" || ids[2] != "orker-b3" {
		t.Fatalf("aws Orkers = %v, want by id", ids)
	}
	certs := declared(build, "certs")
	if !certs.GetDiffers() || certs.GetType() != "image" || len(certs.GetOrkers()) != 3 {
		t.Fatalf("build's certs = %v, want it to differ", certs)
	}
	if b3 := certs.GetOrkers()[2]; b3.GetOrkerId() != "orker-b3" || b3.GetInfo().GetImageDigest() != "sha256:bb" {
		t.Fatalf("orker-b3's certs = %v, want its own declaration", b3)
	}

	if len(gpu.GetProviders()) != 1 || declared(gpu, "aws").GetDiffers() {
		t.Fatalf("gpu's providers = %v, want aws alone, alike", gpu.GetProviders())
	}
	for _, pool := range got.GetPools() {
		if len(pool.GetUnansweredOrkers()) != 1 || pool.GetUnansweredOrkers()[0] != "orker-zz" {
			t.Fatalf("%s's unanswered = %v, want orker-zz, whose pool cannot be told", pool.GetPool(), pool.GetUnansweredOrkers())
		}
	}
}

// TestListProviders_AnOrkerThatLacksAProviderMakesItDiffer: a provider an
// answering Orker of the pool does not declare differs, and its type is the
// one most Orkers declare.
func TestListProviders_AnOrkerThatLacksAProviderMakesItDiffer(t *testing.T) {
	fleet := providerFleet()
	fleet.described["orker-b2"].Providers = fleet.described["orker-b2"].Providers[:1]
	fleet.described["orker-b3"].Providers = []*orkstackv1.ProviderInfo{
		{Name: "aws", Type: "aws"}, {Name: "certs", Type: "vault"}}
	svc := api.NewService(api.Config{Fleet: fleet})
	build := listProviders(t, svc, "build").GetPools()[0]
	certs := declared(build, "certs")
	if !certs.GetDiffers() || len(certs.GetOrkers()) != 2 {
		t.Fatalf("certs = %v, want it to differ, declared by two", certs)
	}
	// One Orker each: the first type by name.
	if certs.GetType() != "image" {
		t.Fatalf("certs type = %q, want image (a tie goes to the first by name)", certs.GetType())
	}
	if declared(build, "aws").GetDiffers() {
		t.Fatalf("aws differs: %v", declared(build, "aws"))
	}
}

// TestListProviders_APoolNarrowsTheAnswer: a pool answers that pool alone; a
// pool no answering Orker serves still lists the Orkers that did not
// answer; a name no pool can have is refused before the fleet is read.
func TestListProviders_APoolNarrowsTheAnswer(t *testing.T) {
	fleet := providerFleet()
	svc := api.NewService(api.Config{Fleet: fleet})
	got := listProviders(t, svc, "gpu")
	if len(got.GetPools()) != 1 || got.GetPools()[0].GetPool() != "gpu" {
		t.Fatalf("pool gpu answered %v", got.GetPools())
	}
	none := listProviders(t, svc, "etl")
	if len(none.GetPools()) != 1 || len(none.GetPools()[0].GetProviders()) != 0 ||
		len(none.GetPools()[0].GetUnansweredOrkers()) != 1 {
		t.Fatalf("pool etl answered %v, want no providers and orker-zz unanswered", none.GetPools())
	}
	fleet.failures = nil
	delete(fleet.described, "orker-zz")
	fleet.presence = fleet.presence[:4]
	if empty := listProviders(t, svc, "etl"); len(empty.GetPools()) != 0 {
		t.Fatalf("a pool nobody serves answered %v, want nothing", empty.GetPools())
	}

	reads := fleet.observeOrkers
	_, err := svc.ListProviders(context.Background(), connect.NewRequest(&orkstackv1.ListProvidersRequest{Pool: "Not A Pool"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("an invalid pool = %v, want invalid_argument", err)
	}
	if fleet.observeOrkers != reads {
		t.Fatal("an invalid pool read the fleet")
	}
}

// TestListProviders_NoFleetIsUnavailable: an engine with no fleet wired, or
// a cluster that cannot be read, answers unavailable, never "no providers".
func TestListProviders_NoFleetIsUnavailable(t *testing.T) {
	if _, err := api.NewService(api.Config{}).ListProviders(context.Background(),
		connect.NewRequest(&orkstackv1.ListProvidersRequest{})); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("no fleet = %v, want unavailable", err)
	}
	fleet := providerFleet()
	fleet.observeEr = errors.New("cluster unreachable")
	if _, err := api.NewService(api.Config{Fleet: fleet}).ListProviders(context.Background(),
		connect.NewRequest(&orkstackv1.ListProvidersRequest{})); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("an unreadable cluster = %v, want unavailable", err)
	}
}

// TestListProviders_ReadAtIsTheEngineClock: the answer says when the fleet
// was read, on the engine's clock.
func TestListProviders_ReadAtIsTheEngineClock(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	clock := &stepClock{now: start}
	at := start.Add(3 * time.Second)
	fleet := &readingFleet{stubFleet: providerFleet(), onRead: func() { clock.set(at) }}
	svc := api.NewService(api.Config{Fleet: fleet, Now: clock.Now})
	if got := listProviders(t, svc, "").GetReadAt(); got == nil || !got.AsTime().Equal(at) {
		t.Fatalf("read_at = %v, want %v", got, at)
	}
}

// TestListProviders_DoesNotShareTheOrkersAnswer: the answer is a copy, so a
// caller changing it changes no later answer.
func TestListProviders_DoesNotShareTheOrkersAnswer(t *testing.T) {
	svc := api.NewService(api.Config{Fleet: providerFleet()})
	first := listProviders(t, svc, "build")
	declared(first.GetPools()[0], "aws").GetOrkers()[0].Info.Name = "changed"
	if again := listProviders(t, svc, "build"); !proto.Equal(declared(again.GetPools()[0], "aws").GetOrkers()[0].GetInfo(),
		&orkstackv1.ProviderInfo{Name: "aws", Type: "aws"}) {
		t.Fatalf("a later answer shows %v", declared(again.GetPools()[0], "aws").GetOrkers()[0].GetInfo())
	}
}

// TestListProviders_WhatAProviderDidNeverMakesItDiffer: two Orkers whose
// last calls ended differently declare the provider alike; two whose
// session tag settings differ do not.
func TestListProviders_WhatAProviderDidNeverMakesItDiffer(t *testing.T) {
	fleet := providerFleet()
	fleet.described["orker-b1"].Providers = []*orkstackv1.ProviderInfo{{Name: "aws", Type: "aws",
		AwsSessionTags: &orkstackv1.AwsSessionTags{Enabled: true}, LastResult: &orkstackv1.ProviderResult{Ok: true}}}
	fleet.described["orker-b2"].Providers = []*orkstackv1.ProviderInfo{{Name: "aws", Type: "aws",
		AwsSessionTags: &orkstackv1.AwsSessionTags{Enabled: true}, LastResult: &orkstackv1.ProviderResult{Code: "AccessDenied"}}}
	fleet.described["orker-b3"].Providers = []*orkstackv1.ProviderInfo{{Name: "aws", Type: "aws",
		AwsSessionTags: &orkstackv1.AwsSessionTags{Enabled: true}}}
	svc := api.NewService(api.Config{Fleet: fleet})
	if aws := declared(listProviders(t, svc, "build").GetPools()[0], "aws"); aws.GetDiffers() {
		t.Fatalf("aws differs by what it did last: %v", aws)
	}
	fleet.described["orker-b3"].Providers[0].AwsSessionTags.Enabled = false
	if aws := declared(listProviders(t, svc, "build").GetPools()[0], "aws"); !aws.GetDiffers() {
		t.Fatalf("aws declared with session tags on and off does not differ: %v", aws)
	}
}

// TestListProviders_WriteMountsArePartOfTheDeclaration: two Orkers whose
// vault provider issues on different write mounts declare it otherwise, and
// the inventory carries the mounts through.
func TestListProviders_WriteMountsArePartOfTheDeclaration(t *testing.T) {
	fleet := providerFleet()
	mounts := func(kind string) []*orkstackv1.ProviderInfo {
		return []*orkstackv1.ProviderInfo{{Name: "zulu", Type: "vault", VaultWriteMounts: []*orkstackv1.VaultWriteMount{{Mount: "certs", Kind: kind}}}}
	}
	fleet.described["orker-b1"].Providers = mounts("pki")
	fleet.described["orker-b2"].Providers = mounts("pki")
	fleet.described["orker-b3"].Providers = mounts("pki")
	svc := api.NewService(api.Config{Fleet: fleet})
	zulu := declared(listProviders(t, svc, "build").GetPools()[0], "zulu")
	if zulu.GetDiffers() || zulu.GetOrkers()[0].GetInfo().GetVaultWriteMounts()[0].GetKind() != "pki" {
		t.Fatalf("zulu alike = %v", zulu)
	}
	fleet.described["orker-b3"].Providers = mounts("ssh")
	if zulu := declared(listProviders(t, svc, "build").GetPools()[0], "zulu"); !zulu.GetDiffers() {
		t.Fatalf("zulu with another kind of write mount does not differ: %v", zulu)
	}
}
