package api_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
)

// TestListOrkers_CarriesEachOrkersIdentityFacts: a row carries its own
// Orker's identity facts, as that Orker described them, so Admin → Pools
// can show them per Orker; another Orker's row carries none of them, and an
// Orker that did not answer carries only its unavailable reason.
func TestListOrkers_CarriesEachOrkersIdentityFacts(t *testing.T) {
	fleet := threeOrkerFleet()
	confirmed := timestamppb.New(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	providers := []*orkstackv1.ProviderInfo{
		{Name: "aws", Type: "aws"},
		{Name: "certs", Type: "image", ImageDigest: "sha256:ab", Contracts: []int32{1}},
	}
	g1 := fleet.described["orker-g1"]
	g1.IdentityUnsupportedReason = "its storage credential is not confirmed scoped"
	g1.IdentityStorage = orkstackv1.IdentityStorage_IDENTITY_STORAGE_MEMORY
	g1.StoreScope = orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED
	g1.StoreScopeDetail = "metadata/"
	g1.StoreScopeConfirmedAt = confirmed
	g1.ResultsScope = orkstackv1.ResultsScope_RESULTS_SCOPE_BY_NAMESPACE
	g1.Providers = providers
	fleet.described["orker-91c0"].IdentitySupported = true
	fleet.described["orker-91c0"].StoreScope = orkstackv1.StoreScope_STORE_SCOPE_SCOPED

	svc := api.NewService(api.Config{Fleet: fleet})
	rows := map[string]*orkstackv1.Orker{}
	for _, row := range listOrkers(t, svc, &orkstackv1.ListOrkersRequest{}) {
		rows[row.GetOrkerId()] = row
	}

	got := rows["orker-g1"]
	if got.GetIdentitySupported() || got.GetIdentityUnsupportedReason() != g1.IdentityUnsupportedReason ||
		got.GetIdentityStorage() != orkstackv1.IdentityStorage_IDENTITY_STORAGE_MEMORY ||
		got.GetStoreScope() != orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED || got.GetStoreScopeDetail() != "metadata/" ||
		!proto.Equal(got.GetStoreScopeConfirmedAt(), confirmed) ||
		got.GetResultsScope() != orkstackv1.ResultsScope_RESULTS_SCOPE_BY_NAMESPACE {
		t.Fatalf("orker-g1's row = %v, want its own identity facts", got)
	}
	if len(got.GetProviders()) != 2 || !proto.Equal(got.GetProviders()[1], providers[1]) {
		t.Fatalf("orker-g1's providers = %v, want %v", got.GetProviders(), providers)
	}

	other := rows["orker-91c0"]
	if !other.GetIdentitySupported() || other.GetStoreScope() != orkstackv1.StoreScope_STORE_SCOPE_SCOPED ||
		other.GetIdentityUnsupportedReason() != "" || len(other.GetProviders()) != 0 || other.GetStoreScopeConfirmedAt() != nil {
		t.Fatalf("orker-91c0's row = %v, want only its own facts", other)
	}

	if quiet := rows["orker-7f3a"]; quiet.GetIdentitySupported() || quiet.GetStoreScope() != orkstackv1.StoreScope_STORE_SCOPE_UNSPECIFIED ||
		len(quiet.GetProviders()) != 0 || quiet.GetStoreScopeConfirmedAt() != nil {
		t.Fatalf("orker-7f3a described none and carries %v", quiet)
	}

	down := rows["orker-c001"]
	if down.GetUnavailableReason() == "" || down.GetIdentitySupported() || down.GetStoreScope() != orkstackv1.StoreScope_STORE_SCOPE_UNSPECIFIED ||
		len(down.GetProviders()) != 0 {
		t.Fatalf("an Orker that did not answer carries %v", down)
	}
}
