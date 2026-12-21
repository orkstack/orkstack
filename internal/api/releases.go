package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Releases (docs/DEPLOY.md §3): which build of OrkStack takes new runs, and
// the one judgement that decides whether another may.
//
// Nothing here holds a release. Every answer is the cluster's routing, drain
// verdict and run index, read on the call, plus the Orker inventory
// ListOrkers serves — so any replica answers identically, including a replica
// of another release. The two writes are one cluster call each, after the
// same check that fills Release.blockers, and the cluster's own guards stay on
// underneath it.

const (
	// releaseRunsListed is how many of a release's runs a read lists.
	releaseRunsListed = 10
	// releaseRoutingWait bounds how long a write waits for the engine's own
	// channel to report the new routing before answering unconfirmed.
	releaseRoutingWait = 10 * time.Second
)

// errNoReleases is the answer when this replica has no cluster seam.
var errNoReleases = errors.New("this engine is not wired to a cluster, so it cannot read or change releases")

// The fixed sentences a release read or write answers with. A cluster error can carry a channel name or an
// internal attribute name, so its text is logged by the engine and never
// forwarded.
const (
	releaseMsgPermission  = "the cluster does not allow this engine to read or change this deployment's releases"
	releaseMsgRefusedFmt  = "the cluster refused to change which release takes new runs, and nothing was changed: the releases changed while this request ran, or a pool the current release served recently has no Orker of release %s polling it. Run \"orkctl release status\" and decide again."
	releaseMsgForgotFmt   = "release %s is no longer known to the cluster"
	releaseMsgWriteUnsure = "the cluster did not confirm the change in time; \"orkctl release status\" shows whether it happened"
	releaseMsgReadDown    = "the cluster did not answer for this deployment's releases"
	releaseMsgInternal    = "the cluster rejected the request; the engine log has the cause"
	releaseMsgRunsUnknown = "the run index could not be asked which runs execute on this release"
)

// releaseClusterError maps a cluster error onto a Connect code and one fixed
// sentence, by its type and by whether it came from the write.
func releaseClusterError(err error, write bool, buildID string) *connect.Error {
	code, message := releaseErrorSentence(err, write, buildID)
	return connect.NewError(code, errors.New(message))
}

func releaseErrorSentence(err error, write bool, buildID string) (connect.Code, string) {
	var (
		denied      *serviceerror.PermissionDenied
		failed      *serviceerror.FailedPrecondition
		notFound    *serviceerror.NotFound
		deadline    *serviceerror.DeadlineExceeded
		unavailable *serviceerror.Unavailable
		canceled    *serviceerror.Canceled
	)
	switch {
	case errors.As(err, &denied):
		return connect.CodePermissionDenied, releaseMsgPermission
	case write && errors.As(err, &failed):
		return connect.CodeFailedPrecondition, fmt.Sprintf(releaseMsgRefusedFmt, buildID)
	case write && errors.As(err, &notFound):
		return connect.CodeNotFound, fmt.Sprintf(releaseMsgForgotFmt, buildID)
	case errors.As(err, &deadline), errors.As(err, &unavailable), errors.As(err, &canceled),
		errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		if write {
			return connect.CodeUnavailable, releaseMsgWriteUnsure
		}
		return connect.CodeUnavailable, releaseMsgReadDown
	default:
		return connect.CodeInternal, releaseMsgInternal
	}
}

// releaseRunCount is one release's ReleaseRuns answer: the count, or the
// error that stands in for it.
type releaseRunCount struct {
	n    int64
	runs []*orkstackv1.Run
	err  error
	// paused is how many of them are paused, where the cluster indexes paused
	// runs; a count that could not be read is logged and reads as 0.
	paused int64
	// queued is how many wait for a concurrency slot, where the cluster
	// indexes queued runs.
	queued int64
	// resumable is how many failed runs of it could be resumed while it runs;
	// 0 where this engine resumes none.
	resumable int64
	// identity is how many of them use task identity; identityUnknown says
	// why it was not counted, and is empty when it was.
	identity        int64
	identityUnknown string
	// encrypted is how many of them have encrypted payloads; encryptedUnknown
	// says why it was not counted, and is empty when it was.
	encrypted        int64
	encryptedUnknown string
}

// The sentences an identity-run count that was not taken stands for.
const (
	identityRunsNotIndexed = "the cluster does not index them (docs/DEPLOY.md §4, \"Rolling back past task identity\")"
	identityRunsNotRead    = "the run index could not be asked; ask again"
	identityRunsMoving     = "the run index changed while it was read; ask again"
)

// The sentence an encrypted-run count that was not taken stands for, where
// it differs from the identity-run one.
const encryptedRunsNotIndexed = "the cluster does not index them (docs/DEPLOY.md §4, \"Rolling back past payload encryption\")"

// encryptedRunsUnknown is identityRunsUnknown for the runs whose payloads are
// encrypted.
func encryptedRunsUnknown(ok bool, err error) string {
	switch {
	case err != nil:
		return identityRunsNotRead
	case !ok:
		return encryptedRunsNotIndexed
	}
	return ""
}

// identityRunsUnknown is the sentence for an identity-run count the cluster
// did not give: ok false is an index it does not keep, err one it could not
// be asked; the cluster's own text is logged, never forwarded.
func identityRunsUnknown(ok bool, err error) string {
	switch {
	case err != nil:
		return identityRunsNotRead
	case !ok:
		return identityRunsNotIndexed
	}
	return ""
}

// ListReleases is the deployment's releases as the cluster routes them.
//
// Filters select release rows only: every other response field is the
// deployment's, and blockers are judged against the whole deployment. A
// build_id EQUALS filter is a pushdown — only that release's runs are
// counted — and an unknown build is an empty list, never NotFound.
func (s *Service) ListReleases(
	ctx context.Context,
	req *connect.Request[orkstackv1.ListReleasesRequest],
) (*connect.Response[orkstackv1.ListReleasesResponse], error) {
	set, err := compileFilters(req.Msg)
	if err != nil {
		return nil, err
	}
	if s.releases == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errNoReleases)
	}
	only, _ := set.Equality("build_id")
	resp, _, err := s.releaseSnapshot(ctx, only)
	if err != nil {
		return nil, err
	}
	kept := resp.Releases[:0]
	for _, release := range resp.GetReleases() {
		if set.Match(release) {
			kept = append(kept, release)
		}
	}
	resp.Releases = kept
	return connect.NewResponse(resp), nil
}

// releaseSnapshot is one ListReleases answer plus the observation a write
// judges and passes back. only != "" keeps one release in the response;
// every judgement still uses the whole deployment.
func (s *Service) releaseSnapshot(ctx context.Context, only string) (*orkstackv1.ListReleasesResponse, engine.ReleaseObservation, error) {
	obs, err := s.releases.ObserveReleases(ctx)
	if errors.Is(err, engine.ErrNotVersioned) {
		resp := &orkstackv1.ListReleasesResponse{DeploymentName: obs.DeploymentName}
		n, ok, ierr := s.releases.RunningIdentityRuns(ctx)
		if ierr != nil {
			s.logger.Warn("list releases: the runs that use task identity could not be counted", "error", ierr)
		}
		resp.UnversionedOpenIdentityRuns, resp.UnversionedIdentityRunsUnavailableReason = n, identityRunsUnknown(ok, ierr)
		if resp.UnversionedIdentityRunsUnavailableReason != "" {
			resp.UnversionedOpenIdentityRuns = 0
		}
		en, eok, eerr := s.releases.RunningEncryptedRuns(ctx)
		if eerr != nil {
			s.logger.Warn("list releases: the runs with encrypted payloads could not be counted", "error", eerr)
		}
		resp.UnversionedOpenEncryptedRuns, resp.UnversionedEncryptedRunsUnavailableReason = en, encryptedRunsUnknown(eok, eerr)
		if resp.UnversionedEncryptedRunsUnavailableReason != "" {
			resp.UnversionedOpenEncryptedRuns = 0
		}
		resp.ObservedAt = timestamppb.New(s.now())
		return resp, obs, nil
	}
	if err != nil {
		return nil, obs, releaseClusterError(err, false, only)
	}

	known := map[string]bool{}
	for _, release := range obs.Releases {
		known[release.BuildID] = true
	}
	// Rule 5 of the judgement subtracts every release's count from the total
	// while no release is current, so every count is needed then even when
	// only one release is shown.
	var counted []string
	switch {
	case obs.Routing.Current == "" || only == "":
		for _, release := range obs.Releases {
			counted = append(counted, release.BuildID)
		}
	case known[only]:
		counted = []string{only}
	}

	var (
		wg         sync.WaitGroup
		inventory  []*orkstackv1.Orker
		invErr     error
		counts     = make([]releaseRunCount, len(counted))
		running    int64
		runningErr error
		// runningIdentity is the deployment's open runs that use task
		// identity, read only while no release is current.
		runningIdentity    int64
		runningIdentityOK  bool
		runningIdentityErr error
		// runningEncrypted is the same for the runs with encrypted payloads.
		runningEncrypted    int64
		runningEncryptedOK  bool
		runningEncryptedErr error
	)
	var caps releaseCapabilities
	wg.Add(3)
	go func() {
		defer wg.Done()
		inventory, invErr = s.orkerInventory(ctx)
	}()
	go func() {
		defer wg.Done()
		caps = s.readReleaseCapabilities(ctx)
	}()
	go func() {
		defer wg.Done()
		inParallel(len(counted), func(i int) {
			n, runs, err := s.releases.ReleaseRuns(ctx, counted[i], releaseRunsListed)
			counts[i] = releaseRunCount{n: n, runs: runs, err: err}
			if err != nil {
				counts[i].identityUnknown = identityRunsNotRead
				counts[i].encryptedUnknown = identityRunsNotRead
			}
			if err == nil && n > 0 {
				paused, _, perr := s.releases.ReleasePausedRuns(ctx, counted[i])
				if perr != nil {
					s.logger.Warn("list releases: the paused runs of a release could not be counted",
						"build_id", counted[i], "error", perr)
				}
				counts[i].paused = paused
				queued, _, qerr := s.releases.ReleaseQueuedRuns(ctx, counted[i])
				if qerr != nil {
					s.logger.Warn("list releases: the queued runs of a release could not be counted",
						"build_id", counted[i], "error", qerr)
				}
				counts[i].queued = queued
				identity, ok, ierr := s.releases.ReleaseIdentityRuns(ctx, counted[i])
				if ierr != nil {
					s.logger.Warn("list releases: the runs that use task identity on a release could not be counted",
						"build_id", counted[i], "error", ierr)
				}
				counts[i].identityUnknown = identityRunsUnknown(ok, ierr)
				if counts[i].identityUnknown == "" {
					counts[i].identity = identity
				}
			}
			if err == nil && n > 0 {
				encrypted, ok, eerr := s.releases.ReleaseEncryptedRuns(ctx, counted[i])
				if eerr != nil {
					s.logger.Warn("list releases: the runs with encrypted payloads on a release could not be counted",
						"build_id", counted[i], "error", eerr)
				}
				counts[i].encryptedUnknown = encryptedRunsUnknown(ok, eerr)
				if counts[i].encryptedUnknown == "" {
					counts[i].encrypted = encrypted
				}
			}
			if s.resumes && err == nil {
				// A drained release's 0 says nothing is lost by stopping it, so
				// a count that could not be read makes its runs unknown.
				counts[i].resumable, counts[i].err = s.releases.ReleaseResumableRuns(ctx, counted[i])
			}
		})
		if obs.Routing.Current == "" {
			running, runningErr = s.releases.RunningRuns(ctx)
			runningIdentity, runningIdentityOK, runningIdentityErr = s.releases.RunningIdentityRuns(ctx)
			runningEncrypted, runningEncryptedOK, runningEncryptedErr = s.releases.RunningEncryptedRuns(ctx)
		}
	}()
	wg.Wait()

	runs := make(map[string]releaseRunCount, len(counted))
	for i, build := range counted {
		runs[build] = counts[i]
		if counts[i].err != nil {
			s.logger.Warn("list releases: the run index could not be asked about a release",
				"build_id", build, "error", counts[i].err)
		}
	}
	if runningErr != nil {
		s.logger.Warn("list releases: the runs in flight could not be counted", "error", runningErr)
	}
	if runningIdentityErr != nil {
		s.logger.Warn("list releases: the runs that use task identity could not be counted", "error", runningIdentityErr)
	}

	if runningEncryptedErr != nil {
		s.logger.Warn("list releases: the runs with encrypted payloads could not be counted", "error", runningEncryptedErr)
	}

	resp := &orkstackv1.ListReleasesResponse{
		DeploymentName:            obs.DeploymentName,
		Versioned:                 true,
		UnversionedEngineReplicas: int32(obs.EngineReplicas[""]),
		Revision:                  obs.Routing.Revision(),
	}
	if obs.Routing.Current == "" {
		resp.UnversionedOpenIdentityRuns, resp.UnversionedIdentityRunsUnavailableReason =
			unversionedIdentityRuns(obs, runs, runningIdentity, runningIdentityOK, runningIdentityErr)
		resp.UnversionedOpenEncryptedRuns, resp.UnversionedEncryptedRunsUnavailableReason =
			unversionedEncryptedRuns(obs, runs, runningEncrypted, runningEncryptedOK, runningEncryptedErr)
	}
	if invErr != nil {
		s.logger.Warn("list releases: the Orker inventory could not be read", "error", invErr)
		resp.OrkersUnavailableReason = "the Orker list could not be read: " + inventorySentence(invErr)
	}

	// Attribute the inventory: an answered row goes to its release when the
	// cluster still knows that release; every other row belongs to none.
	byBuild := map[string][]*orkstackv1.Orker{}
	for _, row := range inventory {
		if row.GetUnavailableReason() == "" && row.GetBuildId() != "" && known[row.GetBuildId()] {
			byBuild[row.GetBuildId()] = append(byBuild[row.GetBuildId()], row)
			continue
		}
		resp.UnattributedOrkers = append(resp.UnattributedOrkers, row)
	}
	incomplete := invErr != nil
	for _, row := range resp.UnattributedOrkers {
		if row.GetUnavailableReason() != "" {
			incomplete = true
		}
	}

	for _, observed := range obs.Releases {
		if only != "" && observed.BuildID != only {
			continue
		}
		release := &orkstackv1.Release{
			BuildId:        observed.BuildID,
			Role:           releaseRole(observed, obs.Routing),
			EngineReplicas: int32(obs.EngineReplicas[observed.BuildID]),
			Orkers:         byBuild[observed.BuildID],
			PoolsServed:    poolsServed(byBuild[observed.BuildID]),
			DrainState:     observed.DrainState,
		}
		if !observed.FirstSeenAt.IsZero() {
			release.FirstSeenAt = timestamppb.New(observed.FirstSeenAt)
		}
		switch release.Role {
		case orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT:
			if !obs.CurrentSince.IsZero() {
				release.RoleSince = timestamppb.New(obs.CurrentSince)
			}
		case orkstackv1.ReleaseRole_RELEASE_ROLE_RAMPING:
			release.RampPercent = obs.Routing.RampPercent
			if !obs.RampingSince.IsZero() {
				release.RoleSince = timestamppb.New(obs.RampingSince)
			}
		}
		if observed.DrainState != orkstackv1.ReleaseDrainState_RELEASE_DRAIN_STATE_UNSPECIFIED && !observed.DrainCheckedAt.IsZero() {
			release.DrainCheckedAt = timestamppb.New(observed.DrainCheckedAt)
		}
		if count, ok := runs[observed.BuildID]; ok && count.err == nil {
			release.RunsInFlight = int32(count.n)
			release.Runs = withoutTraceparents(count.runs)
			release.PausedRuns = count.paused
			release.QueuedRuns = count.queued
			release.ResumableRuns = count.resumable
			release.OpenIdentityRuns, release.IdentityRunsUnavailableReason = count.identity, count.identityUnknown
			release.OpenEncryptedRuns, release.EncryptedRunsUnavailableReason = count.encrypted, count.encryptedUnknown
		} else {
			release.RunsUnavailableReason = releaseMsgRunsUnknown
			release.IdentityRunsUnavailableReason = identityRunsNotRead
			release.EncryptedRunsUnavailableReason = identityRunsNotRead
		}
		for _, row := range release.GetOrkers() {
			release.EventSourceInstances += int64(row.GetServiceHost().GetInstances())
		}
		if incomplete {
			// An Orker that did not answer may host instances: not a figure.
			release.EventSourceInstances = -1
		}
		if n, err := s.releases.ReleaseEventSources(ctx, observed.BuildID); err != nil {
			s.logger.Warn("list releases: the event sources on a release could not be counted", "build_id", observed.BuildID, "error", err)
			release.EventSources = -1
		} else {
			release.EventSources = int32(min(n, 1<<31-1))
		}
		if release.Role != orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT {
			release.Blockers = judgeRelease(observed.BuildID, obs, inventory, invErr, runs, running, runningErr, caps)
		}
		release.Drained = releaseDrained(release, incomplete)
		release.UnservedPools = unservedPools(release, observed, incomplete)
		resp.Releases = append(resp.Releases, release)
	}
	sortReleases(resp.Releases)
	resp.ObservedAt = timestamppb.New(s.now())
	return resp, obs, nil
}

// unversionedIdentityRuns is how many runs that use task identity run on no
// release while none is current: the deployment's, less every release's. A
// count any of them lacks makes it unknown, and so does a deployment count
// below their sum, which says the two reads saw different runs: never a
// difference that reads low.
func unversionedIdentityRuns(obs engine.ReleaseObservation, runs map[string]releaseRunCount,
	total int64, ok bool, err error) (int64, string) {
	return unversionedRuns(obs, runs, total, identityRunsUnknown(ok, err),
		func(c releaseRunCount) (int64, string) { return c.identity, c.identityUnknown })
}

// unversionedEncryptedRuns is unversionedIdentityRuns for the runs whose
// payloads are encrypted.
func unversionedEncryptedRuns(obs engine.ReleaseObservation, runs map[string]releaseRunCount,
	total int64, ok bool, err error) (int64, string) {
	return unversionedRuns(obs, runs, total, encryptedRunsUnknown(ok, err),
		func(c releaseRunCount) (int64, string) { return c.encrypted, c.encryptedUnknown })
}

// unversionedRuns is the deployment's total less every release's own count,
// where unknown is the sentence for a total that could not be taken and pick
// reads one release's count and its sentence.
func unversionedRuns(obs engine.ReleaseObservation, runs map[string]releaseRunCount,
	total int64, unknown string, pick func(releaseRunCount) (int64, string)) (int64, string) {
	if unknown != "" {
		return 0, unknown
	}
	for _, release := range obs.Releases {
		count, counted := runs[release.BuildID]
		if !counted {
			return 0, identityRunsNotRead
		}
		n, why := pick(count)
		if why != "" {
			return 0, why
		}
		total -= n
	}
	if total < 0 {
		return 0, identityRunsMoving
	}
	return total, ""
}

// inventorySentence is the fixed cause of an inventory that could not be
// read, in the read sentences' words.
func inventorySentence(err error) string {
	if errors.Is(err, errNoFleet) {
		return "this engine cannot list Orkers"
	}
	_, message := releaseErrorSentence(err, false, "")
	return message
}

// releaseRole is a release's role in the deployment (docs/DEPLOY.md §3).
func releaseRole(observed engine.ObservedRelease, routing engine.Routing) orkstackv1.ReleaseRole {
	switch {
	case routing.Current != "" && observed.BuildID == routing.Current:
		return orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT
	case routing.Ramping != "" && observed.BuildID == routing.Ramping:
		return orkstackv1.ReleaseRole_RELEASE_ROLE_RAMPING
	case observed.HasServed:
		return orkstackv1.ReleaseRole_RELEASE_ROLE_PREVIOUS
	default:
		return orkstackv1.ReleaseRole_RELEASE_ROLE_CANDIDATE
	}
}

// poolsServed is every pool with an answered, uncordoned row, sorted.
func poolsServed(rows []*orkstackv1.Orker) []string {
	seen := map[string]bool{}
	pools := []string{}
	for _, row := range rows {
		if row.GetUnavailableReason() != "" || row.GetCordoned() || row.GetPool() == "" || seen[row.GetPool()] {
			continue
		}
		seen[row.GetPool()] = true
		pools = append(pools, row.GetPool())
	}
	sort.Strings(pools)
	return pools
}

// unservedPools are the pools a release with runs in flight has served on
// which no answered Orker of it takes work now, sorted: its tasks there wait
// for one, because a pinned run's tasks never move to another release
// (AGENTS.md §7.2). Nothing is listed that cannot be known: an unreadable run
// count, release description or Orker inventory lists none.
func unservedPools(release *orkstackv1.Release, observed engine.ObservedRelease, inventoryIncomplete bool) []string {
	if release.GetRunsUnavailableReason() != "" || release.GetRunsInFlight() == 0 ||
		observed.DescribeErr != nil || inventoryIncomplete {
		return nil
	}
	served := map[string]bool{}
	for _, pool := range release.GetPoolsServed() {
		served[pool] = true
	}
	var pools []string
	for _, pool := range observed.RegisteredPools {
		if !served[pool] {
			pools = append(pools, pool)
		}
	}
	sort.Strings(pools)
	return pools
}

// releaseDrained is the one condition under which a release's processes
// may be stopped.
func releaseDrained(release *orkstackv1.Release, inventoryIncomplete bool) bool {
	role := release.GetRole()
	clusterDrained := role == orkstackv1.ReleaseRole_RELEASE_ROLE_PREVIOUS &&
		release.GetDrainState() == orkstackv1.ReleaseDrainState_RELEASE_DRAIN_STATE_DRAINED
	if !clusterDrained && role != orkstackv1.ReleaseRole_RELEASE_ROLE_CANDIDATE {
		return false
	}
	if release.GetRunsUnavailableReason() != "" {
		// The cluster's own drain verdict is the authority; an unreadable
		// index is not evidence of a run. A candidate has no such verdict.
		if !clusterDrained {
			return false
		}
	} else if release.GetRunsInFlight() != 0 {
		return false
	}
	if inventoryIncomplete {
		return false
	}
	for _, row := range release.GetOrkers() {
		if row.GetOpenPins() > 0 {
			return false
		}
	}
	return true
}

// sortReleases is the contract's order: CURRENT, RAMPING, CANDIDATEs newest
// first, PREVIOUS newest first (by first_seen_at, then build_id).
func sortReleases(releases []*orkstackv1.Release) {
	rank := func(role orkstackv1.ReleaseRole) int {
		switch role {
		case orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT:
			return 0
		case orkstackv1.ReleaseRole_RELEASE_ROLE_RAMPING:
			return 1
		case orkstackv1.ReleaseRole_RELEASE_ROLE_CANDIDATE:
			return 2
		default:
			return 3
		}
	}
	sort.SliceStable(releases, func(i, j int) bool {
		a, b := releases[i], releases[j]
		if rank(a.GetRole()) != rank(b.GetRole()) {
			return rank(a.GetRole()) < rank(b.GetRole())
		}
		at, bt := a.GetFirstSeenAt().AsTime(), b.GetFirstSeenAt().AsTime()
		if !at.Equal(bt) {
			return at.After(bt)
		}
		return a.GetBuildId() < b.GetBuildId()
	})
}

// judgeRelease lists every reason target may not take new runs. It is pure:
// same inputs, same blockers, same order. It is the ONLY place the check
// lives; PromoteRelease and RampRelease refuse on exactly its output.
func judgeRelease(target string, obs engine.ReleaseObservation, inventory []*orkstackv1.Orker,
	invErr error, runs map[string]releaseRunCount, running int64, runningErr error,
	caps releaseCapabilities) []*orkstackv1.ReleaseBlocker {
	if obs.Routing.Current != "" && target == obs.Routing.Current {
		return nil
	}
	var blockers []*orkstackv1.ReleaseBlocker
	add := func(kind orkstackv1.ReleaseBlockerKind, pool, message string) {
		blockers = append(blockers, &orkstackv1.ReleaseBlocker{Kind: kind, Pool: pool, Message: message})
	}

	// 1. Engine.
	if obs.EngineReplicas[target] == 0 {
		add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_NO_ENGINE, "", fmt.Sprintf(
			"no engine of release %s is running, so a run sent to it would never start. "+
				"Start ork with ORK_BUILD_ID=%s and ORK_DEPLOYMENT_NAME=%s.", target, target, obs.DeploymentName))
	}

	// 2. Inventory.
	poolsJudged := true
	var answered []*orkstackv1.Orker
	if invErr != nil {
		add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "", fmt.Sprintf(
			"the Orker list could not be read, so whether release %s serves every pool in use cannot be "+
				"established; ask again.", target))
		poolsJudged = false
	} else {
		var silent []string
		for _, row := range inventory {
			if row.GetUnavailableReason() != "" {
				silent = append(silent, row.GetOrkerId())
				continue
			}
			answered = append(answered, row)
		}
		if len(silent) > 0 {
			sort.Strings(silent)
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "", fmt.Sprintf(
				"%d Orker(s) did not answer (%s), so their release and pool are unknown; an Orker that "+
					"stopped leaves the list within %d seconds — ask again.", len(silent), idList(silent),
				int(engine.DefaultPollerFreshness/time.Second)))
		}
	}
	sort.SliceStable(answered, func(i, j int) bool { return answered[i].GetOrkerId() < answered[j].GetOrkerId() })

	if poolsJudged {
		// 3. Pools in use.
		serves := map[string]bool{}
		cordonedIn := map[string]*orkstackv1.Orker{} // first cordoned row of the target, per pool
		for _, row := range answered {
			if row.GetBuildId() != target {
				continue
			}
			if row.GetCordoned() {
				if cordonedIn[row.GetPool()] == nil {
					cordonedIn[row.GetPool()] = row
				}
				continue
			}
			serves[row.GetPool()] = true
		}
		// evidence is the first reason each pool is in use: an Orker of another
		// release (or of none) first, by orker_id; then the cluster's own
		// evidence on the pools the current and ramping releases registered.
		evidence := map[string]string{}
		for _, row := range answered {
			if row.GetBuildId() == target || row.GetPool() == "" || evidence[row.GetPool()] != "" {
				continue
			}
			evidence[row.GetPool()] = orkerServesEvidence(row)
		}
		for _, other := range []string{obs.Routing.Current, obs.Routing.Ramping} {
			if other == "" || other == target {
				continue
			}
			observed := observedRelease(obs, other)
			if observed == nil {
				continue
			}
			if observed.DescribeErr != nil {
				add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "", fmt.Sprintf(
					"the pools release %s served could not be read; ask again.", other))
				continue
			}
			for _, pool := range observed.RegisteredPools {
				// A pool the target serves passes whatever its use, and one an
				// Orker already shows in use is judged on that evidence.
				if serves[pool] || evidence[pool] != "" {
					continue
				}
				use, ok := obs.PoolUse[pool]
				if !ok {
					continue
				}
				if use.Err != nil {
					add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, pool, fmt.Sprintf(
						"whether pool %q has work waiting could not be read; ask again.", pool))
					evidence[pool] = unmeasured
					continue
				}
				if text := poolUseEvidence(use); text != "" {
					evidence[pool] = text
				}
			}
		}
		var inUse []string
		for pool, text := range evidence {
			if text != unmeasured && !serves[pool] {
				inUse = append(inUse, pool)
			}
		}
		sort.Strings(inUse)
		for _, pool := range inUse {
			nobody := "no Orker of release " + target + " serves it"
			if row := cordonedIn[pool]; row != nil {
				why := row.GetCordonReason()
				switch {
				case why != "":
				case row.GetStoreOutage() != nil:
					why = row.GetStoreOutage().GetReason()
				case row.GetStopping() != nil:
					why = "the orker is stopping"
				}
				nobody = fmt.Sprintf("no uncordoned Orker of release %s serves it (%s of release %s is cordoned: %s)",
					target, row.GetOrkerId(), target, strconv.Quote(why))
			}
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_POOL_NOT_SERVED, pool, fmt.Sprintf(
				"pool %q is in use (%s) and %s, so tasks its runs send there would not run on its own Orkers. "+
					"Start one with ORK_BUILD_ID=%s ORK_ORKER_POOL=%s.", pool, evidence[pool], nobody, target, pool))
		}

		// 4. Pin hosts.
		pinHost := map[string]*orkstackv1.Orker{}
		targetHosts := map[string]bool{}
		for _, row := range answered {
			if row.GetMaxConcurrentPins() <= 0 {
				continue
			}
			if row.GetBuildId() == target {
				if !row.GetCordoned() {
					targetHosts[row.GetPool()] = true
				}
				continue
			}
			if pinHost[row.GetPool()] == nil {
				pinHost[row.GetPool()] = row
			}
		}
		var pinPools []string
		for pool := range pinHost {
			if serves[pool] && !targetHosts[pool] {
				pinPools = append(pinPools, pool)
			}
		}
		sort.Strings(pinPools)
		for _, pool := range pinPools {
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_PINS_NOT_HOSTED, pool, fmt.Sprintf(
				"pool %q hosts pins (%s) and no Orker of release %s in it hosts pins, so a pin its runs open "+
					"there would open on another release's Orker. Start one with ORK_BUILD_ID=%s ORK_ORKER_POOL=%s "+
					"ORK_ORKER_MAX_PINS=1 (or more; set the same value on every Orker of the pool).",
				pool, pinHostEvidence(pinHost[pool]), target, target, pool))
		}

		// 4b. Source hosts: a pool whose Orkers of another release host
		// event-source instances needs a fit, uncordoned source host of the
		// target, or its sources would have nowhere to run once handed over.
		hosting := map[string]*orkstackv1.Orker{}
		targetSourceHosts := map[string]bool{}
		for _, row := range answered {
			sh := row.GetServiceHost()
			if row.GetBuildId() == target {
				if sh.GetMaxInstances() > 0 && sh.GetFit() && !row.GetCordoned() {
					targetSourceHosts[row.GetPool()] = true
				}
				continue
			}
			// The busiest host of the pool names it, the first by id of equals.
			if h := hosting[row.GetPool()]; sh.GetInstances() > 0 && (h == nil || sh.GetInstances() > h.GetServiceHost().GetInstances() ||
				sh.GetInstances() == h.GetServiceHost().GetInstances() && row.GetOrkerId() < h.GetOrkerId()) {
				hosting[row.GetPool()] = row
			}
		}
		var sourcePools []string
		for pool := range hosting {
			if !targetSourceHosts[pool] {
				sourcePools = append(sourcePools, pool)
			}
		}
		sort.Strings(sourcePools)
		for _, pool := range sourcePools {
			h := hosting[pool]
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_SOURCES_NOT_HOSTED, pool, fmt.Sprintf(
				"pool %q hosts event-source instances (%s of release %s hosts %d) and no fit source host of release %s in it takes them, "+
					"so its sources would have nowhere to run. Start one with ORK_BUILD_ID=%s ORK_ORKER_POOL=%s "+
					"ORK_ORKER_EVENT_SOURCE_MAX_INSTANCES=1 (or more; set the same value on every Orker of the pool).",
				pool, h.GetOrkerId(), h.GetBuildId(), h.GetServiceHost().GetInstances(), target, target, pool))
		}
	}

	// 5. Runs started before versioning.
	if obs.Routing.Current == "" {
		failed := runningErr != nil
		var versioned int64
		for _, release := range obs.Releases {
			count, ok := runs[release.BuildID]
			if !ok || count.err != nil {
				failed = true
				continue
			}
			versioned += count.n
		}
		unversioned := running - versioned
		if unversioned < 0 {
			unversioned = 0
		}
		switch {
		case failed:
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "",
				"whether runs started before versioning are still executing could not be counted; ask again.")
		case unversioned > 0:
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERSIONED_RUNS, "", fmt.Sprintf(
				"%d run(s) started before any release was current are still executing; making release %s take "+
					"new runs moves them onto it at their next step, which fails them if its code differs from the "+
					"build that started them. Let them finish first — \"orkctl namespace update NS --hold REASON\" "+
					"stops new ones meanwhile (docs/DEPLOY.md §3.5).", unversioned, target))
		}
	}

	// 5. Capabilities runs still open need (E88 §7.1, "Mixed fleet"): while a
	// concurrency limit has runs holding or waiting, every engine of the
	// release must hold limits, or a run sent to it starts without its slot.
	if caps.asked {
		switch {
		case caps.gatesErr != nil:
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "", fmt.Sprintf(
				"whether runs with concurrency limits are open could not be read, so whether release %s can hold "+
					"them cannot be established; ask again.", target))
		case caps.openGates == 0:
		case caps.enginesErr != nil:
			add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_UNVERIFIED, "", fmt.Sprintf(
				"the engine processes could not be listed, so whether release %s can hold the concurrency limits "+
					"runs hold now cannot be established; ask again.", target))
		default:
			// An engine of the target says its build; one that names none is
			// unversioned and runs no run the target is routed (an engine
			// with no engine of the target is NO_ENGINE above).
			lacking := 0
			for _, e := range caps.engines {
				if e.Description.BuildID == target && !slices.Contains(engine.IdentityCapabilities(e.Identity), engine.CapabilityConcurrency) {
					lacking++
				}
			}
			if lacking > 0 {
				add(orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_CAPABILITY_MISSING, "", fmt.Sprintf(
					"%s of release %s cannot hold concurrency limits, and %d concurrency limits are open, so a "+
						"run sent to it could start without its limit. Run the release's engines at a build with "+
						"concurrency limits, or let the limited runs finish first.",
					engineProcessCount(lacking), target, caps.openGates))
			}
		}
	}
	return blockers
}

// releaseCapabilities is what judgeRelease reads of the capabilities open
// runs need: how many concurrency limits are held or waited on, and the
// engine processes with what each advertises. asked is false where the
// engine reads no limit (no concurrency reader wired), and the check is
// then not made.
type releaseCapabilities struct {
	asked      bool
	openGates  int64
	gatesErr   error
	engines    []engine.EnginePresence
	enginesErr error
}

// engineProcessCount is "1 engine process" or "N engine processes".
func engineProcessCount(n int) string {
	if n == 1 {
		return "1 engine process"
	}
	return fmt.Sprintf("%d engine processes", n)
}

// readReleaseCapabilities reads releaseCapabilities: the open limits, and
// only when some are open the engines. Fails closed: a read that fails is
// an UNVERIFIED blocker, never a pass.
func (s *Service) readReleaseCapabilities(ctx context.Context) releaseCapabilities {
	if s.concurrencyReader == nil {
		return releaseCapabilities{}
	}
	caps := releaseCapabilities{asked: true}
	caps.openGates, caps.gatesErr = s.concurrencyReader.OpenGates(ctx)
	if caps.gatesErr != nil {
		s.logger.Warn("list releases: the open concurrency limits could not be counted", "error", caps.gatesErr)
		return caps
	}
	if caps.openGates == 0 {
		return caps
	}
	if s.enginePresence == nil {
		caps.enginesErr = errors.New("this engine is not wired to read the engine processes")
		return caps
	}
	caps.engines, caps.enginesErr = s.enginePresence.ObserveEngines(ctx)
	if caps.enginesErr != nil {
		s.logger.Warn("list releases: the engine processes could not be listed", "error", caps.enginesErr)
	}
	return caps
}

// unmeasured marks a pool whose use could not be read: already reported as
// UNVERIFIED, and not in use by any evidence.
const unmeasured = "\x00unmeasured"

func observedRelease(obs engine.ReleaseObservation, build string) *engine.ObservedRelease {
	for i := range obs.Releases {
		if obs.Releases[i].BuildID == build {
			return &obs.Releases[i]
		}
	}
	return nil
}

// orkerServesEvidence is rule 3(a)'s evidence for one row of another release.
func orkerServesEvidence(row *orkstackv1.Orker) string {
	text := row.GetOrkerId() + " of release " + row.GetBuildId() + " serves it"
	if row.GetBuildId() == "" {
		text = row.GetOrkerId() + ", started without ORK_BUILD_ID, serves it"
	}
	switch {
	case row.GetStoreOutage() != nil:
		text += " (cordoned: object storage unreachable)"
	case row.GetStopping() != nil && row.GetCordonReason() == "":
		text += " (stopping)"
	case row.GetCordoned():
		text += " (cordoned)"
	}
	return text
}

// pinHostEvidence names the pin host that makes a pool host pins.
func pinHostEvidence(row *orkstackv1.Orker) string {
	if row.GetBuildId() == "" {
		return row.GetOrkerId() + ", started without ORK_BUILD_ID, is a pin host"
	}
	return row.GetOrkerId() + " of release " + row.GetBuildId() + " is a pin host"
}

// poolUseEvidence is rule 3(b)'s evidence, the first that applies, or "" when
// the cluster shows no use.
func poolUseEvidence(use engine.PoolUse) string {
	switch {
	case use.Backlog == 1:
		return "1 task is waiting there"
	case use.Backlog > 1:
		return fmt.Sprintf("%d tasks are waiting there", use.Backlog)
	case use.AddRate > 0:
		return "it received work in the last minute"
	case use.LivePollers > 0:
		return "an Orker this list cannot show is polling it (one started before Orkers could be listed)"
	default:
		return ""
	}
}

// idList renders up to five ids, then "…".
func idList(ids []string) string {
	const shown = 5
	if len(ids) <= shown {
		return strings.Join(ids, ", ")
	}
	return strings.Join(ids[:shown], ", ") + ", …"
}

// releaseWritable is the steps both writes share: the snapshot, and the
// refusals that precede any judgement.
func (s *Service) releaseWritable(ctx context.Context, buildID, expected string) (*orkstackv1.ListReleasesResponse, *orkstackv1.Release, engine.ReleaseObservation, error) {
	resp, obs, err := s.releaseSnapshot(ctx, buildID)
	if err != nil {
		return nil, nil, obs, err
	}
	if !resp.GetVersioned() {
		return nil, nil, obs, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"no release of deployment %s has registered with the cluster; start ork and orker with "+
				"ORK_BUILD_ID set first (docs/DEPLOY.md §1)", resp.GetDeploymentName()))
	}
	var target *orkstackv1.Release
	for _, release := range resp.GetReleases() {
		if release.GetBuildId() == buildID {
			target = release
		}
	}
	if target == nil {
		return nil, nil, obs, connect.NewError(connect.CodeNotFound, fmt.Errorf(
			"no release %s is known to the cluster; start its ork and orker with ORK_BUILD_ID=%s, "+
				"then run \"orkctl release status\"", buildID, buildID))
	}
	if expected != "" && expected != resp.GetRevision() {
		current, ramping := "none", "nothing is ramping"
		if obs.Routing.Current != "" {
			current = obs.Routing.Current
		}
		if obs.Routing.Ramping != "" {
			ramping = fmt.Sprintf("ramping is now %s at %g%%", obs.Routing.Ramping, obs.Routing.RampPercent)
		}
		return nil, nil, obs, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"the releases changed since you read them (current is now %s, %s); run \"orkctl release status\" "+
				"and decide again", current, ramping))
	}
	return resp, target, obs, nil
}

// refuseOnBlockers refuses a write onto a release that has blockers.
func refuseOnBlockers(target *orkstackv1.Release) error {
	if len(target.GetBlockers()) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "release %s cannot take new runs yet:", target.GetBuildId())
	for _, blocker := range target.GetBlockers() {
		b.WriteString("\n  - ")
		b.WriteString(blocker.GetMessage())
	}
	return connect.NewError(connect.CodeFailedPrecondition, errors.New(b.String()))
}

// confirmRouting is the write's last step: an AwaitRouting error is logged and read as
// unconfirmed, never as a failed write — the write already happened.
func (s *Service) confirmRouting(ctx context.Context, want engine.Routing) bool {
	confirmed, err := s.releases.AwaitRouting(ctx, want, releaseRoutingWait)
	if err != nil {
		s.logger.Warn("release routing could not be confirmed on the engine's channel",
			"current", want.Current, "ramping", want.Ramping, "error", err)
		return false
	}
	return confirmed
}

// PromoteRelease makes one release take every new run.
func (s *Service) PromoteRelease(
	ctx context.Context,
	req *connect.Request[orkstackv1.PromoteReleaseRequest],
) (*connect.Response[orkstackv1.PromoteReleaseResponse], error) {
	build := req.Msg.GetBuildId()
	if build == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("build_id is required: it names the release"))
	}
	if s.releases == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errNoReleases)
	}
	resp, target, obs, err := s.releaseWritable(ctx, build, req.Msg.GetExpectedRevision())
	if err != nil {
		return nil, err
	}
	if target.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT {
		return connect.NewResponse(&orkstackv1.PromoteReleaseResponse{
			Changed: false, PreviousBuildId: build, RoutingConfirmed: true, Revision: resp.GetRevision(),
		}), nil
	}
	if err := refuseOnBlockers(target); err != nil {
		return nil, err
	}
	if !req.Msg.GetAbandonIdentityRuns() {
		if err := s.refuseStrandedIdentityRuns(ctx, build); err != nil {
			return nil, err
		}
	}
	if !req.Msg.GetAbandonEncryptedRuns() {
		if err := s.refuseStrandedEncryptedRuns(ctx, build); err != nil {
			return nil, err
		}
	}
	want := engine.Routing{Current: build, Ramping: obs.Routing.Ramping, RampPercent: obs.Routing.RampPercent}
	if obs.Routing.Ramping == build {
		want.Ramping, want.RampPercent = "", 0
	}
	reservation, err := s.beginRoutingChange(ctx, obs, want, artifacts.ClaimRoutingOpPromote, build)
	if err != nil {
		return nil, err
	}
	if err := s.releases.SetRouting(ctx, obs, want); err != nil {
		if cerr := s.endRoutingChange(ctx, reservation, false); cerr != nil {
			s.logger.Warn("release promote: the failed routing change's claim protocol reservation could not be cleared",
				"build_id", build, "error", cerr)
		}
		return nil, releaseClusterError(err, true, build)
	}
	if err := s.endRoutingChange(ctx, reservation, true); err != nil {
		return nil, err
	}
	confirmed := s.confirmRouting(ctx, want)
	s.logger.Info("release promoted", "build_id", build, "previous", obs.Routing.Current,
		"routing_confirmed", confirmed)
	return connect.NewResponse(&orkstackv1.PromoteReleaseResponse{
		Changed:          true,
		PreviousBuildId:  obs.Routing.Current,
		RoutingConfirmed: confirmed,
		Revision:         want.Revision(),
	}), nil
}

// refuseStrandedIdentityRuns refuses to make build current while runs that
// use task identity are open, or cannot be counted, and an engine of build
// cannot carry them: they would stop until one that can returns (docs/DEPLOY.md §4, "Rolling back past task identity"). A build
// every engine of which advertises engine.CapabilityWorkloadIdentity carries
// them, and is not asked to count. A ramp sends new runs only and never
// comes here.
func (s *Service) refuseStrandedIdentityRuns(ctx context.Context, build string) error {
	lacking, why := s.enginesLackingIdentity(ctx, build)
	if lacking == 0 && why == "" {
		return nil
	}
	open, ok, err := s.releases.RunningIdentityRuns(ctx)
	switch {
	case err != nil:
		s.logger.Warn("promote release: the runs that use task identity could not be counted", "build_id", build, "error", err)
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
			"release %s may not carry runs that use task identity, and those open could not be counted; ask again, "+
				"or pass --abandon-identity-runs to promote it anyway", build))
	case !ok:
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"release %s may not carry runs that use task identity (%s), and whether any are open cannot be counted: "+
				"the cluster does not index them. Pass --abandon-identity-runs to promote it anyway (docs/UPGRADING.md)",
			build, why))
	case open == 0:
		return nil
	}
	// A run on build itself counts too: one there could only have been
	// started by an engine that carried it, and is stranded the same way.
	runs := "runs that use task identity are"
	if open == 1 {
		runs = "run that uses task identity is"
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%d %s open, and release %s cannot carry them (%s): they would stop until an engine that can carry "+
			"them returns. Let them finish, or pass --abandon-identity-runs to promote it anyway (docs/UPGRADING.md)",
		open, runs, build, why))
}

// enginesLackingIdentity is how many engine processes of build do not
// advertise engine.CapabilityWorkloadIdentity, and why, in words; why is
// also set when the engines could not be listed, which counts as lacking.
func (s *Service) enginesLackingIdentity(ctx context.Context, build string) (int, string) {
	return s.enginesLackingCapability(ctx, build, engine.CapabilityWorkloadIdentity, "task identity")
}

// enginesLackingPayloadEncryption is how many engine processes of build do
// not advertise engine.CapabilityPayloadEncryption, and why, in words, as
// enginesLackingIdentity answers it.
func (s *Service) enginesLackingPayloadEncryption(ctx context.Context, build string) (int, string) {
	return s.enginesLackingCapability(ctx, build, engine.CapabilityPayloadEncryption, "payload encryption")
}

// enginesLackingCapability is how many engine processes of build do not
// advertise capability; what names it in the reason.
func (s *Service) enginesLackingCapability(ctx context.Context, build, capability, what string) (int, string) {
	if s.enginePresence == nil {
		return 0, "this engine cannot list the engine processes to check"
	}
	engines, err := s.enginePresence.ObserveEngines(ctx)
	if err != nil {
		s.logger.Warn("promote release: the engine processes could not be listed", "build_id", build, "error", err)
		return 0, "the engine processes could not be listed to check"
	}
	listed, lacking := 0, 0
	for _, e := range engines {
		if e.Description.BuildID != build {
			continue
		}
		listed++
		if !slices.Contains(engine.IdentityCapabilities(e.Identity), capability) {
			lacking++
		}
	}
	switch {
	case listed == 0:
		// The cluster's view and the engines' presence are two reads; an
		// engine not yet listed is not one known to carry them.
		return 0, "no engine process of it is listed to check"
	case lacking == 0:
		return 0, ""
	}
	return lacking, engineProcessCount(lacking) + " of it lack " + what
}

// refuseStrandedEncryptedRuns refuses to make build current while runs whose
// payloads are encrypted are open, or cannot be counted, and an engine of
// build cannot read them: they would stop until one that can returns
// (docs/DEPLOY.md §4, "Rolling back past payload encryption"). A build every
// engine of which advertises engine.CapabilityPayloadEncryption reads them,
// and is not asked to count. A ramp sends new runs only and never comes here.
func (s *Service) refuseStrandedEncryptedRuns(ctx context.Context, build string) error {
	lacking, why := s.enginesLackingPayloadEncryption(ctx, build)
	if lacking == 0 && why == "" {
		return nil
	}
	open, ok, err := s.releases.RunningEncryptedRuns(ctx)
	switch {
	case err != nil:
		s.logger.Warn("promote release: the runs with encrypted payloads could not be counted", "build_id", build, "error", err)
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
			"release %s may not read runs with encrypted payloads, and those open could not be counted; ask again, "+
				"or pass --abandon-encrypted-runs to promote it anyway", build))
	case !ok:
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"release %s may not read runs with encrypted payloads (%s), and whether any are open cannot be counted: "+
				"the cluster does not index them. Pass --abandon-encrypted-runs to promote it anyway (docs/UPGRADING.md)",
			build, why))
	case open == 0:
		return nil
	}
	// A run on build itself counts too: one there could only have been
	// started by an engine that read it, and is stranded the same way.
	runs := "runs with encrypted payloads are"
	if open == 1 {
		runs = "run with encrypted payloads is"
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%d %s open, and release %s cannot read them (%s): they would stop until an engine that can read "+
			"them returns. Let them finish, or pass --abandon-encrypted-runs to promote it anyway (docs/UPGRADING.md)",
		open, runs, build, why))
}

// RampRelease sends a share of new runs to one release that is not current.
func (s *Service) RampRelease(
	ctx context.Context,
	req *connect.Request[orkstackv1.RampReleaseRequest],
) (*connect.Response[orkstackv1.RampReleaseResponse], error) {
	build, percent := req.Msg.GetBuildId(), req.Msg.GetPercent()
	if build == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("build_id is required: it names the release"))
	}
	if percent < 0 || percent > 100 {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("percent is 1–100 to ramp a release, or 0 to stop its ramp; %d is neither", percent))
	}
	if s.releases == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errNoReleases)
	}
	resp, target, obs, err := s.releaseWritable(ctx, build, req.Msg.GetExpectedRevision())
	if err != nil {
		return nil, err
	}
	if target.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"release %s is current; it already takes every new run that is not ramped elsewhere", build))
	}
	ramping := target.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_RAMPING
	want := engine.Routing{Current: obs.Routing.Current}
	if percent == 0 {
		if !ramping {
			return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("release %s is not ramping", build))
		}
		// No judgement: stopping a ramp only takes new runs away from a release.
	} else {
		if ramping && obs.Routing.RampPercent == float32(percent) {
			return connect.NewResponse(&orkstackv1.RampReleaseResponse{
				Changed: false, PreviousBuildId: build, PreviousPercent: obs.Routing.RampPercent,
				RoutingConfirmed: true, Revision: resp.GetRevision(),
			}), nil
		}
		if err := refuseOnBlockers(target); err != nil {
			return nil, err
		}
		want.Ramping, want.RampPercent = build, float32(percent)
	}
	reservation, err := s.beginRoutingChange(ctx, obs, want, artifacts.ClaimRoutingOpRamp, build)
	if err != nil {
		return nil, err
	}
	if err := s.releases.SetRouting(ctx, obs, want); err != nil {
		if cerr := s.endRoutingChange(ctx, reservation, false); cerr != nil {
			s.logger.Warn("release ramp: the failed routing change's claim protocol reservation could not be cleared",
				"build_id", build, "error", cerr)
		}
		return nil, releaseClusterError(err, true, build)
	}
	if err := s.endRoutingChange(ctx, reservation, true); err != nil {
		return nil, err
	}
	confirmed := s.confirmRouting(ctx, want)
	s.logger.Info("release ramped", "build_id", build, "percent", percent,
		"previous", obs.Routing.Ramping, "previous_percent", obs.Routing.RampPercent,
		"routing_confirmed", confirmed)
	return connect.NewResponse(&orkstackv1.RampReleaseResponse{
		Changed:          true,
		PreviousBuildId:  obs.Routing.Ramping,
		PreviousPercent:  obs.Routing.RampPercent,
		RoutingConfirmed: confirmed,
		Revision:         want.Revision(),
	}), nil
}
