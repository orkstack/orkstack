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
// retention unconfirmed, said at error and on the Admin page; and
// retentionStaleAfter how many cleanup intervals a check may be old before
// it is no longer read as current.
const (
	retentionUnconfirmedAfter = 3
	retentionStaleAfter       = 3
)

// RetentionCheck is one pass's check of the cluster's retention.
type RetentionCheck struct {
	// Outcome is RetentionConfirmed, RetentionShort or RetentionCheckFailed.
	Outcome string
	// Found is the retention the cluster keeps and Needed what OrkStack
	// needs. A failed check carries the last short pair forward (ShortBefore),
	// so an unreadable cluster never clears a warning.
	Found, Needed time.Duration
	// ShortBefore says a failed check follows a short one whose numbers it
	// carries.
	ShortBefore bool
	// Reason says why a check failed, in words a reader can act on.
	Reason string
	// At is when the pass checked; LastConfirmed when a check last found the
	// retention enough, zero when none has on this replica.
	At, LastConfirmed time.Time
	// Failures is how many checks in a row could not be made.
	Failures int
	// AtRisk is how many finished runs the pass could not confirm have an
	// archive while the retention is short: each is deleted at its close plus
	// Found, before OrkStack retires it. AtRiskLowerBound says the cluster's
	// list could not be read to its end, so there may be more.
	// EarliestDeletion is when the first of them is, zero when none.
	AtRisk           int
	AtRiskLowerBound bool
	EarliestDeletion time.Time
}

// Warning is what GetRetentionPolicy and the Admin page carry while the
// check does not hold: the cluster's retention short of what is needed, or
// not confirmed for retentionUnconfirmedAfter checks in a row. Empty
// otherwise. It names no Temporal object: only the two numbers, the runs and
// a time.
func (c RetentionCheck) Warning() string {
	switch {
	case c.Outcome == RetentionShort:
		return c.shortWords()
	case c.Outcome == RetentionCheckFailed && c.ShortBefore:
		return c.shortWords() + " " + c.unconfirmedWords("It could not be checked again")
	case c.Outcome == RetentionCheckFailed && c.Failures >= retentionUnconfirmedAfter:
		return c.unconfirmedWords("The cluster's retention has not been confirmed")
	}
	return ""
}

// WarningAt is Warning as read at now, for a sweep that passes every
// interval: a check older than retentionStaleAfter intervals is stale, and
// said so even when it confirmed, since a stalled sweep checks nothing.
func (c RetentionCheck) WarningAt(now time.Time, interval time.Duration) string {
	w := c.Warning()
	if interval > 0 && now.Sub(c.At) > retentionStaleAfter*interval {
		stale := fmt.Sprintf("The cluster's retention has not been checked since %s.", c.At.UTC().Format(time.RFC3339))
		if w == "" {
			return stale
		}
		return w + " " + stale
	}
	return w
}

func (c RetentionCheck) shortWords() string {
	w := fmt.Sprintf("The cluster keeps finished runs for %s, and OrkStack needs at least %s: "+
		"the cluster may delete a run before OrkStack retires it into the archive. "+
		"Have the cluster's admin raise its retention, or lower the maximum run retention.",
		retentionFlag(c.Found), retentionFlag(c.Needed))
	if c.AtRisk > 0 || c.AtRiskLowerBound {
		n := fmt.Sprintf("%d", c.AtRisk)
		if c.AtRiskLowerBound {
			n = "at least " + n
		}
		w += fmt.Sprintf(" %s finished runs are not yet archived and at risk", n)
		if !c.EarliestDeletion.IsZero() {
			w += fmt.Sprintf("; the first is deleted at %s", c.EarliestDeletion.UTC().Format(time.RFC3339))
		}
		w += "."
	}
	return w
}

func (c RetentionCheck) unconfirmedWords(lead string) string {
	since := "since this engine started"
	if !c.LastConfirmed.IsZero() {
		since = "since " + c.LastConfirmed.UTC().Format(time.RFC3339)
	}
	w := lead + " " + since
	if c.Reason != "" {
		w += ": " + c.Reason
	}
	return w + "."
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
// read of the cluster's retention; unconfirmed and oldest are the finished
// runs it could not confirm have an archive and the earliest close among
// them, partial whether the cluster's list was read to its end.
//
// RunOnce is called by one goroutine (Run's loop), so the read of the
// previous check and the write of this one are not raced.
func (s *Sweeper) checkRetention(ctx context.Context, found time.Duration, foundErr error, unconfirmed int, oldest time.Time, partial bool) RetentionCheck {
	now := s.now()
	s.mu.Lock()
	previous := s.check
	s.mu.Unlock()
	check := RetentionCheck{At: now, LastConfirmed: previous.LastConfirmed}
	var needErr error
	if foundErr == nil && found > 0 {
		askCtx, cancel := context.WithTimeout(ctx, s.questionBudget)
		check.Needed, needErr = s.need(askCtx)
		cancel()
	}
	switch {
	case foundErr != nil || needErr != nil || found <= 0:
		check.Outcome = RetentionCheckFailed
		check.Failures = previous.Failures + 1
		switch {
		case foundErr != nil:
			check.Reason = "the cluster's retention could not be read"
		case found <= 0:
			check.Reason = "the cluster reported no retention"
		default:
			check.Reason = "the maximum run retention could not be read"
		}
		if previous.Outcome == RetentionShort || previous.ShortBefore {
			check.ShortBefore = true
			check.Found, check.Needed = previous.Found, previous.Needed
			check.AtRisk, check.AtRiskLowerBound, check.EarliestDeletion = previous.AtRisk, previous.AtRiskLowerBound, previous.EarliestDeletion
		}
		args := []any{"failures_in_a_row", check.Failures, "reason", check.Reason, "cluster_error", foundErr, "need_error", needErr,
			"last_confirmed", check.LastConfirmed}
		if check.ShortBefore || check.Failures >= retentionUnconfirmedAfter {
			s.logger.Error("the cluster's retention could not be checked: it is not confirmed", args...)
		} else {
			s.logger.Warn("the cluster's retention could not be checked this pass", args...)
		}
	case found < check.Needed:
		check.Outcome, check.Found = RetentionShort, found
		// A short pass is not a failed one, but neither is it a confirmation:
		// the failures in a row carry on through it.
		check.Failures = previous.Failures
		check.AtRisk, check.AtRiskLowerBound = unconfirmed, partial
		if !oldest.IsZero() {
			check.EarliestDeletion = oldest.Add(found)
		}
		s.logger.Error("the cluster keeps finished runs for less than OrkStack needs: it may delete a run before OrkStack retires it",
			"temporal_namespace", s.config.TemporalNamespace, "cluster_retention", found, "needed", check.Needed,
			"runs_at_risk", check.AtRisk, "at_least", partial, "earliest_deletion", check.EarliestDeletion)
	default:
		check.Outcome, check.Found, check.LastConfirmed = RetentionConfirmed, found, now
	}
	s.mu.Lock()
	s.check, s.hasCheck = check, true
	s.mu.Unlock()
	return check
}
