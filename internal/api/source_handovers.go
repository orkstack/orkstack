package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// SourceHandovers lists which release each source runs on. engine.SourcePass
// is one.
type SourceHandovers interface {
	Report(ctx context.Context, scope engine.HandoverScope) (engine.HandoverReport, error)
}

const (
	handoverPageMax = 100
	// handoverSweepEvery is how often a replica makes the first page of a
	// request for every namespace, which describes every source.
	handoverSweepEvery = 10 * time.Second
)

// handoverSweeps limits the sweeps of one replica.
type handoverSweeps struct {
	mu   sync.Mutex
	last time.Time
}

func (h *handoverSweeps) take(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.last.IsZero() && now.Sub(h.last) < handoverSweepEvery {
		return false
	}
	h.last = now
	return true
}

// ListEventSourceHandovers returns which release each source runs on and,
// for one on a release the deployment no longer routes to or one nothing can
// be applied to, what it waits for. A request for every namespace is served
// only where authentication is enforced, and never filtered to what one
// caller may read: it needs event sources read in every namespace. Its first
// page also returns each pool's room and is made at most once in ten seconds
// on a replica.
func (s *Service) ListEventSourceHandovers(ctx context.Context, req *connect.Request[orkstackv1.ListEventSourceHandoversRequest]) (*connect.Response[orkstackv1.ListEventSourceHandoversResponse], error) {
	if _, err := s.sourceReadGuard(); err != nil {
		return nil, err
	}
	all := req.Msg.GetAllNamespaces()
	if all && !s.enforcingAuth() {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New(
			"every namespace's sources are listed only where the deployment enforces authentication; ask for one namespace at a time"))
	}
	size := int(req.Msg.GetPageSize())
	switch {
	case size < 0 || size > handoverPageMax:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("page_size is 0 to %d", handoverPageMax))
	case size == 0:
		size = handoverPageMax
	}
	scope := engine.HandoverScope{All: all, Release: req.Msg.GetRelease(), Size: size}
	if !all {
		ns, err := sourceNamespace(req.Msg.GetNamespace())
		if err != nil {
			return nil, err
		}
		scope.Namespace = ns
	}
	if tok := req.Msg.GetPageToken(); tok != "" {
		raw, err := base64.RawURLEncoding.DecodeString(tok)
		if err != nil || len(raw) == 0 {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("page_token is not one this call returned"))
		}
		scope.After = string(raw)
	}
	if s.sourceHandovers == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine does not run event sources' pass, so it cannot say where they run"))
	}
	if all && scope.After == "" && !s.handoverSweeps.take(s.now()) {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"every namespace's sources were listed on this engine less than %s ago; ask again", handoverSweepEvery))
	}
	report, err := s.sourceHandovers.Report(ctx, scope)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("where event sources run could not be read: %w", err))
	}
	out := &orkstackv1.ListEventSourceHandoversResponse{Rows: report.Rows, PoolRoom: report.Pools}
	if report.Next != "" {
		out.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(report.Next))
	}
	return connect.NewResponse(out), nil
}
