package archive

import (
	"context"
	"fmt"
	"time"
)

// RetentionNeed answers what the cluster's retention must hold now: the
// larger of the maximum run retention and a key's life, plus the margin
// (RetentionController.Enforced of the stored maximum).
type RetentionNeed func(ctx context.Context) (time.Duration, error)

// The outcomes of one pass's retention check.
const (
	RetentionConfirmed   = "confirmed"
	RetentionShort       = "short"
	RetentionCheckFailed = "failed"
)

// retentionUnconfirmedAfter is how many failed checks in a row make the
// retention unconfirmed, said at error and on the Admin page.
const retentionUnconfirmedAfter = 3

// RetentionCheck is one pass's check of the cluster's retention.
type RetentionCheck struct {
	// Outcome is RetentionConfirmed, RetentionShort or RetentionCheckFailed.
	Outcome string
	// Found is the retention the cluster keeps and Needed what OrkStack
	// needs; both are zero when the check failed before reading them.
	Found, Needed time.Duration
	// At is when the pass checked; LastConfirmed when a check last found the
	// retention enough, zero when none has on this replica.
	At, LastConfirmed time.Time
	// Failures is how many checks in a row could not be made.
	Failures int
	// AtRisk is how many finished runs the pass listed while short: each is
	// deleted at its close plus Found, before OrkStack would retire it.
	// EarliestDeletion is when the first of them is, zero when none.
	AtRisk           int
	EarliestDeletion time.Time
}

// Warning is what GetRetentionPolicy and the Admin page carry while the
// check does not hold: the cluster's retention short of what is needed, or
// not confirmed for retentionUnconfirmedAfter checks in a row. Empty
// otherwise.
func (c RetentionCheck) Warning() string {
	switch {
	case c.Outcome == RetentionShort:
		w := fmt.Sprintf("The cluster keeps finished runs for %s, and OrkStack needs at least %s: "+
			"the cluster may delete a run before OrkStack retires it into the archive. "+
			"Have the cluster's admin raise its retention, or lower the maximum run retention.",
			retentionFlag(c.Found), retentionFlag(c.Needed))
		if !c.EarliestDeletion.IsZero() {
			w += fmt.Sprintf(" %d finished runs are at risk; the first is deleted at %s.", c.AtRisk, c.EarliestDeletion.UTC().Format(time.RFC3339))
		}
		return w
	case c.Outcome == RetentionCheckFailed && c.Failures >= retentionUnconfirmedAfter:
		if c.LastConfirmed.IsZero() {
			return "The cluster's retention has not been confirmed since this engine started."
		}
		return fmt.Sprintf("The cluster's retention has not been confirmed since %s.", c.LastConfirmed.UTC().Format(time.RFC3339))
	}
	return ""
}

// WithRetentionCheck makes every pass check the cluster's retention against
// need, read anew each pass.
func (s *Sweeper) WithRetentionCheck(need RetentionNeed) *Sweeper {
	s.need = need
	return s
}

// LastRetentionCheck is this replica's latest pass's check, false when none
// has run or none is wired.
func (s *Sweeper) LastRetentionCheck() (RetentionCheck, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.check, s.hasCheck
}

// checkRetention makes the pass's check. found and foundErr are the pass's
// read of the cluster's retention; examined and oldest are the finished runs
// it listed and the earliest close among them.
func (s *Sweeper) checkRetention(ctx context.Context, found time.Duration, foundErr error, examined int, oldest time.Time) RetentionCheck {
	now := s.now()
	s.mu.Lock()
	previous := s.check
	s.mu.Unlock()
	check := RetentionCheck{At: now, LastConfirmed: previous.LastConfirmed}
	var needErr error
	if foundErr == nil {
		askCtx, cancel := context.WithTimeout(ctx, s.questionBudget)
		check.Needed, needErr = s.need(askCtx)
		cancel()
	}
	switch {
	case foundErr != nil || needErr != nil || found <= 0:
		check.Outcome = RetentionCheckFailed
		check.Failures = previous.Failures + 1
		args := []any{"failures_in_a_row", check.Failures, "cluster_error", foundErr, "need_error", needErr}
		if check.Failures >= retentionUnconfirmedAfter {
			s.logger.Error("the cluster's retention could not be checked: it is not confirmed", append(args, "last_confirmed", check.LastConfirmed)...)
		} else {
			s.logger.Warn("the cluster's retention could not be checked this pass", args...)
		}
	case found < check.Needed:
		check.Outcome, check.Found = RetentionShort, found
		check.AtRisk = examined
		if !oldest.IsZero() {
			check.EarliestDeletion = oldest.Add(found)
		}
		s.logger.Error("the cluster keeps finished runs for less than OrkStack needs: it may delete a run before OrkStack retires it",
			"temporal_namespace", s.config.TemporalNamespace, "cluster_retention", found, "needed", check.Needed,
			"runs_at_risk", check.AtRisk, "earliest_deletion", check.EarliestDeletion)
	default:
		check.Outcome, check.Found, check.LastConfirmed = RetentionConfirmed, found, now
	}
	s.mu.Lock()
	s.check, s.hasCheck = check, true
	s.mu.Unlock()
	return check
}
