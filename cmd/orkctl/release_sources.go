package main

import (
	"fmt"
	"io"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// What a release's commands say of event sources: under a release no longer
// routed to, each source still on it and why; and before a routing change,
// what handing them over takes. The figures come from ListReleases and
// ListEventSourceHandovers; the commands signal no source themselves.

// handoverRows lists the rows of one release, or of every release where
// release is "": of every namespace where the deployment allows it, else of
// the namespace the command names. scoped says which.
func handoverRows(cmd *cobra.Command, g *globalFlags, release string) (rows []*orkstackv1.EventSourceHandoverRow, scoped bool, err error) {
	ctx, cancel := g.unaryContext(cmd)
	defer cancel()
	page := func(req *orkstackv1.ListEventSourceHandoversRequest) error {
		for {
			resp, err := g.eventSourceClient().ListEventSourceHandovers(ctx, connect.NewRequest(req))
			if err != nil {
				return err
			}
			rows = append(rows, resp.Msg.GetRows()...)
			if req.PageToken = resp.Msg.GetNextPageToken(); req.PageToken == "" {
				return nil
			}
		}
	}
	err = page(&orkstackv1.ListEventSourceHandoversRequest{AllNamespaces: true, Release: release})
	if code := connect.CodeOf(err); code == connect.CodePermissionDenied || code == connect.CodeResourceExhausted {
		rows = nil
		return rows, true, page(&orkstackv1.ListEventSourceHandoversRequest{Namespace: g.namespace, Release: release})
	}
	return rows, false, err
}

// sourcePreview is what a routing change to target does to event sources,
// "" where no source runs on another release. read says the rows could be
// listed.
func sourcePreview(resp *orkstackv1.ListReleasesResponse, rows []*orkstackv1.EventSourceHandoverRow, target string, read bool) string {
	var elsewhere int32
	for _, r := range resp.GetReleases() {
		if r.GetBuildId() != target {
			if r.GetEventSources() < 0 {
				return "Whether event sources run on releases the deployment will no longer route to could not be counted: " +
					"any there hand over to " + target + ", which restarts each one's instances once."
			}
			elsewhere += r.GetEventSources()
		}
	}
	if elsewhere == 0 {
		return ""
	}
	if !read {
		return fmt.Sprintf("%s on releases the deployment will no longer route to hand over to %s, which restarts each one's instances once; "+
			"which they are, and the slots they need, could not be listed.", orkerPlural(int(elsewhere), "event source", "event sources"), target)
	}
	var moving []*orkstackv1.EventSourceHandoverRow
	atMostOnce := 0
	for _, row := range rows {
		if row.GetRelease() == "" || row.GetRelease() == target || row.GetDeleting() || row.GetDocumentMissing() || row.GetDocumentNotKnown() {
			continue
		}
		moving = append(moving, row)
		if row.GetDelivery() == orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE {
			atMostOnce++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s on releases the deployment will no longer route to hand over to %s, which restarts each one's instances once.",
		orkerPlural(len(moving), "event source", "event sources"), target)
	if atMostOnce > 0 {
		fmt.Fprintf(&b, " %d of them %s at-most-once and lose%s what is published meanwhile.", atMostOnce, isAre(int32(atMostOnce)), map[bool]string{true: "s"}[atMostOnce == 1])
	}
	free := map[string]int32{}
	if t := findRelease(resp, target); t != nil {
		for _, o := range t.GetOrkers() {
			if sh := o.GetServiceHost(); sh.GetFit() && !o.GetCordoned() {
				free[o.GetPool()] += max(sh.GetMaxInstances()-sh.GetInstances(), 0)
			}
		}
	}
	byPool := map[string][]*orkstackv1.EventSourceHandoverRow{}
	for _, row := range moving {
		byPool[row.GetPool()] = append(byPool[row.GetPool()], row)
	}
	pools := make([]string, 0, len(byPool))
	for p := range byPool {
		pools = append(pools, p)
	}
	sort.Strings(pools)
	for _, pool := range pools {
		need, left, moved := int32(0), free[pool], 0
		for _, row := range byPool[pool] {
			need += row.GetInstances()
			if row.GetInstances() <= left {
				left -= row.GetInstances()
				moved++
			}
		}
		fmt.Fprintf(&b, "\n  pool %q: they need %s; %s's source hosts have %d free, so at most %d move%s now and %d wait%s for room",
			pool, orkerPlural(int(need), "instance slot", "instance slots"), target, free[pool], moved, map[bool]string{true: "s"}[moved == 1],
			len(byPool[pool])-moved, map[bool]string{true: "s"}[len(byPool[pool])-moved == 1])
		if left == 0 {
			b.WriteString("; that leaves no slot spare for a later change")
		}
		b.WriteString(".")
	}
	b.WriteString("\nThe free figure is what is unoccupied now; the engines hand the sources over themselves, as there is room.")
	return b.String()
}

// handoverLine is one source of a release no longer routed to, with why it
// is still there.
func handoverLine(row *orkstackv1.EventSourceHandoverRow) string {
	name := terminalSafe(row.GetNamespace() + "/" + row.GetName())
	switch {
	case row.GetDocumentMissing():
		return fmt.Sprintf("%s (was %s): EVENT_SOURCE_DOCUMENT_MISSING: its document was removed by something other than OrkStack; "+
			"before it is ended, check what the operator's guide asks (docs/DEPLOY.md, \"A source with no document\")", terminalSafe(row.GetId()), name)
	case row.GetDocumentNotKnown():
		return terminalSafe(row.GetId()) + ": not known: ask again"
	}
	suffix := ""
	if row.GetDeleting() {
		suffix = " (being deleted)"
	}
	h := row.GetHandover()
	why := "runs here"
	if row.GetRelease() == "" {
		why = "not started yet"
	}
	if h != nil && h.GetState() == orkstackv1.HandoverState_HANDOVER_STATE_UNSPECIFIED {
		return name + ": " + terminalSafe(h.GetDetail()) + suffix
	}
	switch h.GetState() {
	case orkstackv1.HandoverState_HANDOVER_STATE_WAITING:
		free := "not known"
		if h.GetPoolSlotsFree() >= 0 {
			free = fmt.Sprint(h.GetPoolSlotsFree())
		}
		why = fmt.Sprintf("waiting for its turn and room (needs %d, its pool has %s free)", h.GetSlotsNeeded(), free)
	case orkstackv1.HandoverState_HANDOVER_STATE_HELD:
		why = "held: " + handoverBlocks[h.GetBlock()]
	case orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED:
		why = "blocked: " + handoverBlocks[h.GetBlock()] + `; see docs/DEPLOY.md, "A blocked event source"`
	}
	if !h.GetCarryJudged() && h != nil {
		why += "; whether the current release can carry it was not judged by this engine"
	}
	if r := h.GetAdmissionRefusal(); r != "" {
		why += "; its last roll was refused admission: " + terminalSafe(r)
	}
	return name + ": " + why + suffix
}

// renderReleaseSources prints, under each release that is not current and
// still runs event sources, each one and why.
func renderReleaseSources(cmd *cobra.Command, g *globalFlags, out io.Writer, resp *orkstackv1.ListReleasesResponse) {
	for _, r := range resp.GetReleases() {
		if r.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT || r.GetEventSources() == 0 {
			continue
		}
		rows, scoped, err := handoverRows(cmd, g, r.GetBuildId())
		if err != nil {
			fmt.Fprintf(out, "event sources on %s: could not be listed: %s\n", r.GetBuildId(), terminalSafe(rpcError("list event sources", err).Error()))
			continue
		}
		head := "event sources on " + r.GetBuildId() + ":"
		if scoped {
			head += " (namespace " + resolvedNamespace(g.namespace) + " only: every namespace is listed only where authentication is enforced)"
		}
		fmt.Fprintln(out, head)
		for _, row := range rows {
			fmt.Fprintln(out, "  "+handoverLine(row))
		}
	}
}

// sourcesElsewhere says whether any release but target runs event sources.
func sourcesElsewhere(resp *orkstackv1.ListReleasesResponse, target string) bool {
	for _, r := range resp.GetReleases() {
		if r.GetBuildId() != target && r.GetEventSources() != 0 {
			return true
		}
	}
	return false
}

// rampPreview is what a ramp does to event sources: turned down, the sources
// on the ramping release hand back to the current one; turned up, a release
// with no source host for a pool that hosts sources is refused, and says why
// first. "" where it touches none.
func rampPreview(resp *orkstackv1.ListReleasesResponse, build string, percent int32, rows []*orkstackv1.EventSourceHandoverRow, read bool) string {
	ramping := findRelease(resp, build)
	if percent > 0 {
		var lines []string
		for _, b := range ramping.GetBlockers() {
			if b.GetKind() == orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_SOURCES_NOT_HOSTED {
				lines = append(lines, "This ramp is refused while "+terminalSafe(b.GetMessage()))
			}
		}
		return strings.Join(lines, "\n")
	}
	current := ""
	for _, r := range resp.GetReleases() {
		if r.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT {
			current = r.GetBuildId()
		}
	}
	if ramping == nil || ramping.GetEventSources() == 0 || current == "" {
		return ""
	}
	if ramping.GetEventSources() < 0 {
		return "Whether event sources run on " + build + " could not be counted: any there hand back to " + current + ", which restarts each one's instances once."
	}
	// Only the ramping release's sources hand back now; a release already no
	// longer routed to is handed over by the engines whatever the ramp does.
	only := &orkstackv1.ListReleasesResponse{Releases: []*orkstackv1.Release{ramping, findRelease(resp, current)}}
	var mine []*orkstackv1.EventSourceHandoverRow
	for _, row := range rows {
		if row.GetRelease() == build {
			mine = append(mine, row)
		}
	}
	return sourcePreview(only, mine, current, read)
}

// scopedNote says that a preview counts one namespace's sources only.
func scopedNote(g *globalFlags, scoped bool) string {
	if !scoped {
		return ""
	}
	return "\n(Only namespace " + resolvedNamespace(g.namespace) + "'s sources could be listed: every namespace is listed only where " +
		"authentication is enforced. The figures above are of those sources alone.)"
}
