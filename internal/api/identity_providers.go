package api

import (
	"cmp"
	"context"
	"slices"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/task"
)

// ListProviders answers the providers each pool's Orkers declare, from the
// same inventory ListOrkers reads: each live Orker's own answer, its
// providers passed through the inventory's allow-list (orkerRow). It decides
// nothing; submit asks the pool's Orkers itself.
func (s *Service) ListProviders(
	ctx context.Context,
	req *connect.Request[orkstackv1.ListProvidersRequest],
) (*connect.Response[orkstackv1.ListProvidersResponse], error) {
	want := req.Msg.GetPool()
	if want != "" {
		if err := task.ValidPool(want); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	rows, err := s.orkerInventory(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	readAt := s.now()
	return connect.NewResponse(&orkstackv1.ListProvidersResponse{
		Pools:  poolProviders(rows, want),
		ReadAt: timestamppb.New(readAt),
	}), nil
}

// poolProviders groups rows by pool, keeping only want when it is set. An
// Orker that did not answer serves a pool nobody can tell, so it is listed
// with every pool of the answer, and with want even when no answering Orker
// serves it.
func poolProviders(rows []*orkstackv1.Orker, want string) []*orkstackv1.PoolProviders {
	var unanswered []string
	byPool := map[string][]*orkstackv1.Orker{}
	for _, row := range rows {
		if row.GetUnavailableReason() != "" {
			unanswered = append(unanswered, row.GetOrkerId())
			continue
		}
		if want != "" && row.GetPool() != want {
			continue
		}
		byPool[row.GetPool()] = append(byPool[row.GetPool()], row)
	}
	slices.Sort(unanswered)
	pools := make([]string, 0, len(byPool)+1)
	for pool := range byPool {
		pools = append(pools, pool)
	}
	if want != "" && len(byPool) == 0 && len(unanswered) > 0 {
		pools = append(pools, want)
	}
	slices.Sort(pools)
	out := make([]*orkstackv1.PoolProviders, 0, len(pools))
	for _, pool := range pools {
		out = append(out, &orkstackv1.PoolProviders{
			Pool:             pool,
			Providers:        declaredProviders(byPool[pool]),
			UnansweredOrkers: slices.Clone(unanswered),
		})
	}
	return out
}

// declaredProviders is each provider name the pool's answering Orkers
// declare, by name, with its Orkers by id.
func declaredProviders(orkers []*orkstackv1.Orker) []*orkstackv1.DeclaredProvider {
	slices.SortFunc(orkers, func(a, b *orkstackv1.Orker) int { return cmp.Compare(a.GetOrkerId(), b.GetOrkerId()) })
	byName := map[string]*orkstackv1.DeclaredProvider{}
	for _, orker := range orkers {
		for _, info := range orker.GetProviders() {
			p := byName[info.GetName()]
			if p == nil {
				p = &orkstackv1.DeclaredProvider{Name: info.GetName()}
				byName[info.GetName()] = p
			}
			p.Orkers = append(p.Orkers, &orkstackv1.OrkerProvider{OrkerId: orker.GetOrkerId(), Info: proto.CloneOf(info)})
		}
	}
	out := make([]*orkstackv1.DeclaredProvider, 0, len(byName))
	for _, p := range byName {
		p.Type = commonType(p.GetOrkers())
		p.Differs = len(p.GetOrkers()) < len(orkers) || !allAlike(p.GetOrkers())
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b *orkstackv1.DeclaredProvider) int { return cmp.Compare(a.GetName(), b.GetName()) })
	return out
}

// commonType is the type most of declarations name; the first by name on a
// tie.
func commonType(declarations []*orkstackv1.OrkerProvider) string {
	counts := map[string]int{}
	for _, d := range declarations {
		counts[d.GetInfo().GetType()]++
	}
	best, most := "", 0
	for typ, n := range counts {
		if n > most || (n == most && typ < best) {
			best, most = typ, n
		}
	}
	return best
}

// allAlike reports whether every declaration is the same, setting aside
// what a provider did last, which differs between Orkers without the
// declarations differing.
func allAlike(declarations []*orkstackv1.OrkerProvider) bool {
	if len(declarations) < 2 {
		return true
	}
	first := declarationOnly(declarations[0].GetInfo())
	for _, d := range declarations[1:] {
		if !proto.Equal(first, declarationOnly(d.GetInfo())) {
			return false
		}
	}
	return true
}

// providerOutcomeFields are ProviderInfo's fields that say what a provider
// did rather than how it is declared, named so that a field ProviderInfo
// does not have yet clears nothing.
var providerOutcomeFields = []string{"last_result"}

// declarationOnly is info without its outcome fields.
func declarationOnly(info *orkstackv1.ProviderInfo) *orkstackv1.ProviderInfo {
	out := proto.CloneOf(info)
	fields := out.ProtoReflect().Descriptor().Fields()
	for _, name := range providerOutcomeFields {
		if field := fields.ByName(protoreflect.Name(name)); field != nil {
			out.ProtoReflect().Clear(field)
		}
	}
	return out
}
