package artifacts

import (
	"fmt"
	"log/slog"
	"sync"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/provider"
)

// What a read holds a stored attempt record to.
//
// A record is written by the Orker that ran the attempt, and anything that
// holds an Orker's storage credential can write one. A read therefore takes
// at most AttemptMaxBytes, the most a write stores, and serves a record only
// within the bounds below: each is what create accepts for the field it
// bounds, so a record an honest Orker wrote is never over one. A record over
// a bound, or one that does not decode, is read as a placeholder in its
// place (readAttemptDocument), never as an error that fails the task's whole
// listing, and none of what it says is served.
const (
	// AttemptFieldMaxBytes bounds each string of a record's credentials,
	// identities and profiles that nothing bounds at create: a credential's
	// type and refresh words, which the Orker writes from its own vocabulary,
	// and an identity's token ids and key id, which the issuer makes.
	AttemptFieldMaxBytes = 1 << 10
	// AttemptRunContractsMax bounds the contract labels a run pins for one
	// profile: a set every Orker of the pool serves, so at most one Orker's,
	// whose profile holds at most 8 contracts each accepting at most 8 labels
	// besides its own (internal/orker profiles.go; a test there ties them).
	AttemptRunContractsMax = 8 * (1 + 8)
	// AttemptRecordsPerScopeMax bounds the records a read takes of one task
	// or one item: as many as a task may have attempt slots. The first one
	// past it, in key order, stands as a placeholder for the rest
	// (ReasonAttemptRecordsOverLimit), and none of them is read.
	AttemptRecordsPerScopeMax = MaxAttemptSlots
	// AttemptFillMargin is how far past the run's own attempt count a
	// reader lays out an attempt that left no record (AttemptFillMax).
	AttemptFillMargin = 16
)

// AttemptFillMax is the highest attempt a reader lays out as one that left
// no record, given the attempt the run's own state records for the task
// (TaskRun.attempt). Above it a reader shows only the records that exist.
// It is taken from the run's state and never from a stored key or log: an
// Orker's credential can write any key, and one planted at attempt
// 2147483647 must cost one row, not two billion.
func AttemptFillMax(engineAttempt int32) int32 {
	return max(engineAttempt, 0) + AttemptFillMargin
}

// LimitAttemptRefs keeps, of each scope's refs in the order given (key
// order, which is attempt order), the first AttemptRecordsPerScopeMax, and
// answers, for each scope that had more, the first one it did not keep.
func LimitAttemptRefs(refs []AttemptRef) (kept, cut []AttemptRef) {
	seen := map[AttemptScope]int{}
	for _, ref := range refs {
		scope := AttemptScope{TaskID: ref.TaskID, Item: ref.Item}
		seen[scope]++
		switch n := seen[scope]; {
		case n <= AttemptRecordsPerScopeMax:
			kept = append(kept, ref)
		case n == AttemptRecordsPerScopeMax+1:
			cut = append(cut, ref)
		}
	}
	return kept, cut
}

// OfScopes is refs of the given scopes only: a reader reads the records of
// the tasks and items a run's state names, never what a key under the run
// invents, however many scopes that is.
func OfScopes(refs []AttemptRef, scopes map[AttemptScope]bool) []AttemptRef {
	out := refs[:0:0]
	for _, ref := range refs {
		if scopes[AttemptScope{TaskID: ref.TaskID, Item: ref.Item}] {
			out = append(out, ref)
		}
	}
	return out
}

// AttemptsOverLimit is the placeholder that stands, at ref, for the records
// of its scope a read did not take.
func AttemptsOverLimit(ref AttemptRef, key string) AttemptDocument {
	return attemptPlaceholder(ref, key, ReasonAttemptRecordsOverLimit,
		fmt.Sprintf("more than %d records are stored for this task; from attempt %d on they are not shown", AttemptRecordsPerScopeMax, ref.Attempt))
}

// The reasons a placeholder carries, in its Error.code.
const (
	// ReasonAttemptRecordOverBound: the stored record is over a bound a read
	// holds it to.
	ReasonAttemptRecordOverBound = "ATTEMPT_RECORD_OVER_BOUND"
	// ReasonAttemptRecordUnreadable: the stored record does not decode.
	ReasonAttemptRecordUnreadable = "ATTEMPT_RECORD_UNREADABLE"
	// ReasonAttemptRecordsOverLimit: more records are stored for the task
	// than a read takes (AttemptRecordsPerScopeMax).
	ReasonAttemptRecordsOverLimit = "ATTEMPT_RECORDS_OVER_LIMIT"
)

// CheckAttemptBounds names the first bound record is over, or "". It looks
// only at the lists and strings a reader renders that the byte limit alone
// would let run long; everything else is held by AttemptMaxBytes. Each string
// is held to the longest value create accepts for its field, and never to the
// field's grammar: what an honest Orker writes may be empty (a credential
// that was never issued names no provider), and a name valid when it was
// written must stay readable under later rules.
func CheckAttemptBounds(record *orkstackv1.TaskAttempt) string {
	if n := len(record.GetCredentials()); n > provider.MaxCredentials {
		return fmt.Sprintf("%d credentials, more than %d", n, provider.MaxCredentials)
	}
	for i, c := range record.GetCredentials() {
		if why := overField("credential", i, []field{
			{"name", c.GetName(), provider.MaxCredentialNameBytes},
			{"grant", c.GetGrant(), provider.MaxCredentialNameBytes},
			{"provider", c.GetProvider(), provider.MaxNameBytes},
			{"type", c.GetType(), AttemptFieldMaxBytes},
			{"refresh", c.GetRefresh(), AttemptFieldMaxBytes},
			{"last refresh", c.GetLastRefresh(), AttemptFieldMaxBytes},
		}); why != "" {
			return why
		}
	}
	if n := len(record.GetIdentities()); n > dsl.MaxIdentitiesPerTask {
		return fmt.Sprintf("%d identities, more than %d", n, dsl.MaxIdentitiesPerTask)
	}
	for i, id := range record.GetIdentities() {
		if why := overField("identity", i, []field{
			{"name", id.GetName(), dsl.MaxIdentityNameBytes},
			{"audience", id.GetAudience(), dsl.MaxAudienceBytes},
			{"first token id", id.GetFirstJti(), AttemptFieldMaxBytes},
			{"last token id", id.GetLastJti(), AttemptFieldMaxBytes},
			{"key id", id.GetLastKid(), AttemptFieldMaxBytes},
		}); why != "" {
			return why
		}
	}
	if n := len(record.GetProfiles()); n > dsl.MaxTaskDevices {
		return fmt.Sprintf("%d profiles, more than %d", n, dsl.MaxTaskDevices)
	}
	for i, p := range record.GetProfiles() {
		switch {
		case len(p.GetRunContracts()) > AttemptRunContractsMax:
			return fmt.Sprintf("profile %d pins %d contracts, more than %d", i, len(p.GetRunContracts()), AttemptRunContractsMax)
		case len(p.GetUnitIndices()) > dsl.MaxTaskGPU:
			return fmt.Sprintf("profile %d holds %d units, more than %d", i, len(p.GetUnitIndices()), dsl.MaxTaskGPU)
		}
		fields := []field{{"name", p.GetName(), dsl.MaxSlug}, {"contract", p.GetContract(), dsl.MaxContractLabelBytes}}
		for _, label := range p.GetRunContracts() {
			fields = append(fields, field{"run contract", label, dsl.MaxContractLabelBytes})
		}
		if why := overField("profile", i, fields); why != "" {
			return why
		}
	}
	return ""
}

type field struct {
	name, value string
	most        int
}

// overField names the first of fields longer than its bound, or "".
func overField(what string, i int, fields []field) string {
	for _, f := range fields {
		if n := len(f.value); n > f.most {
			return fmt.Sprintf("%s %d's %s is %d bytes, more than %d", what, i, f.name, n, f.most)
		}
	}
	return ""
}

// readAttemptDocument is one stored record as a read serves it. over says
// the store held more than AttemptMaxBytes under key, so raw is cut. A
// record within its bounds is served with its bytes; any other is a
// placeholder at the key's coordinates, with no bytes, whose error says why
// and quotes nothing the record holds. A record that names another attempt
// than its key is not this attempt's record, and is unreadable as one.
func readAttemptDocument(ref AttemptRef, key string, raw []byte, over bool) AttemptDocument {
	if over {
		return attemptPlaceholder(ref, key, ReasonAttemptRecordOverBound,
			fmt.Sprintf("the stored record of attempt %d is more than %d bytes; it is not shown", ref.Attempt, AttemptMaxBytes))
	}
	record, err := UnmarshalAttempt(raw)
	if err != nil {
		return attemptPlaceholder(ref, key, ReasonAttemptRecordUnreadable,
			fmt.Sprintf("the stored record of attempt %d is not a record this build can read; it is not shown", ref.Attempt))
	}
	if record.GetRunId() != ref.RunID || record.GetTaskId() != ref.TaskID || record.GetAttempt() != ref.Attempt || ItemOf(record.Item) != ref.Item {
		return attemptPlaceholder(ref, key, ReasonAttemptRecordUnreadable,
			fmt.Sprintf("the stored record of attempt %d names another attempt than the one it is stored as; it is not shown", ref.Attempt))
	}
	if isPlaceholderReason(record.GetError().GetCode()) {
		// Only a read makes these; a stored record that carries one is
		// posing as a placeholder, and would read as one to some readers
		// and not to others.
		return attemptPlaceholder(ref, key, ReasonAttemptRecordUnreadable,
			fmt.Sprintf("the stored record of attempt %d carries a reason only a read gives; it is not shown", ref.Attempt))
	}
	if why := CheckAttemptBounds(record); why != "" {
		return attemptPlaceholder(ref, key, ReasonAttemptRecordOverBound,
			fmt.Sprintf("the stored record of attempt %d is over a bound (%s); it is not shown", ref.Attempt, why))
	}
	return AttemptDocument{Ref: ref, Key: key, Raw: raw, Record: record}
}

func attemptPlaceholder(ref AttemptRef, key, code, message string) AttemptDocument {
	// The operator's trace of a stored record a read did not serve: what
	// stands in its place quotes nothing of it.
	if warnedAttempts.first(key) {
		slog.Default().Warn("attempt record not served", "key", key, "reason", code)
	}
	record := &orkstackv1.TaskAttempt{
		SchemaVersion: AttemptSchemaVersion,
		RunId:         ref.RunID,
		TaskId:        ref.TaskID,
		Attempt:       ref.Attempt,
		Error:         &orkstackv1.Error{Code: code, Message: message},
	}
	record.Item = ref.Item.Proto()
	return AttemptDocument{Ref: ref, Key: key, Record: record, Problem: code}
}

// AttemptRecordProblem is the reason record is a placeholder a read stood in
// for a stored record it does not serve, or "". A reader that counts or
// compares what attempts did treats a placeholder as a record it does not
// have.
func AttemptRecordProblem(record *orkstackv1.TaskAttempt) string {
	if record.GetOutcome() != orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED {
		return ""
	}
	if code := record.GetError().GetCode(); isPlaceholderReason(code) {
		return code
	}
	return ""
}

func isPlaceholderReason(code string) bool {
	switch code {
	case ReasonAttemptRecordOverBound, ReasonAttemptRecordUnreadable, ReasonAttemptRecordsOverLimit:
		return true
	}
	return false
}

// warnedAttempts holds the keys a placeholder was logged for, so a record
// read again and again is logged once per process, and the most recent
// warnedAttemptsMax of them are remembered.
var warnedAttempts = &warnedKeys{seen: map[string]bool{}}

const warnedAttemptsMax = 1024

type warnedKeys struct {
	mu    sync.Mutex
	seen  map[string]bool
	order []string
}

// first reports whether key is new, and remembers it.
func (w *warnedKeys) first(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.seen[key] {
		return false
	}
	if len(w.order) >= warnedAttemptsMax {
		delete(w.seen, w.order[0])
		w.order = w.order[1:]
	}
	w.seen[key] = true
	w.order = append(w.order, key)
	return true
}
