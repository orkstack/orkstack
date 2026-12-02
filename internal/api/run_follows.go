package api

import (
	"context"
	"errors"
	"sync"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// maxFollowsMemo bounds followsMemo: past it the memo starts again empty.
const maxFollowsMemo = 256

// followsMemo is what each pinned definition's tasks follow, by the
// definition's digest. A definition never changes under its digest, so an
// entry is never stale; it is a disposable cache, and a miss reads the
// definition again.
type followsMemo struct {
	mu sync.Mutex
	m  map[string]map[string][]string
}

func (m *followsMemo) get(digest string) (map[string][]string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.m[digest]
	return f, ok
}

func (m *followsMemo) put(digest string, f map[string][]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil || len(m.m) >= maxFollowsMemo {
		m.m = map[string]map[string][]string{}
	}
	m.m[digest] = f
}

// applyFollows sets each task row's follows (TaskRun.follows) on a run
// whose results the engine records, from the definition it pinned and only
// when the caller may read that definition: what PlanTask.follows previews.
// A definition that cannot be read, or is not the one pinned, leaves the
// rows without, logged; it never fails the read.
func (s *Service) applyFollows(ctx context.Context, run *orkstackv1.Run) {
	digest := run.GetOrkflowDefinitionDigest()
	if !run.GetResultsRecorded() || digest == "" || len(run.GetTaskRuns()) == 0 {
		return
	}
	readable, err := s.mayReadDefinition(ctx, run)
	if err != nil {
		s.logger.Warn("a run's task rows say nothing of what they follow: whether the caller may read its definition could not be decided",
			"run", run.GetId(), "error", err)
		return
	}
	if !readable {
		return
	}
	follows, ok := s.runFollows.get(digest)
	if !ok {
		wf, err := s.orkflows.Get(ctx, definitionNamespace(run), run.GetOrkflowName(), run.GetOrkflowVersion())
		switch {
		case errors.Is(err, artifacts.ErrNotFound):
			// The version was deleted; the run keeps its snapshot, as
			// pinnedDefinition reads it. Nothing to say on every poll.
			return
		case err != nil:
			if ctx.Err() == nil {
				s.logger.Warn("a run's task rows say nothing of what they follow: the definition it pinned could not be read",
					"run", run.GetId(), "orkflow", run.GetOrkflowName(), "version", run.GetOrkflowVersion(), "error", err)
			}
			return
		case wf.GetDefinitionDigest() != digest:
			s.logger.Warn("a run's task rows say nothing of what they follow: the stored definition is not the one it pinned",
				"run", run.GetId(), "orkflow", run.GetOrkflowName(), "version", run.GetOrkflowVersion(),
				"pinned", digest, "stored", wf.GetDefinitionDigest())
			return
		}
		// What the tasks follow; which tasks complete the run is the
		// admission's and not shown on a row.
		refs, _ := identity.Follows(wf)
		follows = make(map[string][]string, len(refs))
		for task, r := range refs {
			follows[task] = identity.FollowedTasks(r)
		}
		s.runFollows.put(digest, follows)
	}
	for _, row := range run.GetTaskRuns() {
		if f := follows[row.GetTaskId()]; len(f) > 0 {
			row.Follows = append([]string(nil), f...)
		}
	}
}
