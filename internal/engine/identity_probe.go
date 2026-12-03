package engine

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	enumspb "go.temporal.io/api/enums/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// ReasonPoolNoIdentitySupport refuses a run that holds an identity on a pool
// one of whose Orkers does not serve task identity (docs/REASONS.md).
const ReasonPoolNoIdentitySupport = "POOL_NO_IDENTITY_SUPPORT"

// ReasonPoolNoProvider refuses a run whose task logs in through a grant on a
// pool one of whose Orkers does not declare the grant's provider
// (docs/REASONS.md).
const ReasonPoolNoProvider = "POOL_NO_PROVIDER"

// ProviderNeed is the provider a grant is for: the name a deployment declares
// it under, its type as this engine's declaration says, and for a provider
// image the image, by digest (docs/PROVIDER_CONTRACT.md).
type ProviderNeed struct {
	Name, Type, Image string
}

// PoolNoProviderError names the pool, the tasks that need the provider there,
// and the first of the pool's Orkers that does not declare it as this engine
// does.
type PoolNoProviderError struct {
	Namespace, Pool string
	Tasks           []string
	OrkerID         string
	BuildID         string
	Provider, Type  string
	// Declared is the type the Orker declares under the name, "" when it
	// declares none.
	Declared string
	// Why is, for a provider image the Orker declares, why it cannot run it
	// as this engine declares it: another image, no provider profile version
	// in common, or a host unfit to run services.
	Why string
}

func (e *PoolNoProviderError) Error() string {
	what := fmt.Sprintf("does not declare provider %q, or predates providers", e.Provider)
	switch {
	case e.Why != "":
		what = fmt.Sprintf("cannot run provider image %q: %s", e.Provider, boundedOrkerText(e.Why))
	case e.Declared != "":
		what = fmt.Sprintf("declares provider %q as type %q, and this engine as type %q", e.Provider, boundedOrkerText(e.Declared), e.Type)
	}
	return fmt.Sprintf("%s: pool %q (namespace %q, tasks: %s) is served by Orker %q (build %q), which %s: "+
		"every Orker of a pool declares the providers its tasks use (ORK_PROVIDERS; docs/PROVIDERS.md, \"Declaring providers\")",
		ReasonPoolNoProvider, e.Pool, e.Namespace, strings.Join(e.Tasks, ", "), e.OrkerID, e.BuildID, what)
}

// maxOrkerReason bounds the Orker's own reason in a refusal: it is the
// Orker's text, and a submit's answer carries it.
const maxOrkerReason = 512

// PoolNoIdentitySupportError names the pool, its tasks, and the first of its
// Orkers that does not advertise identity_supported, or does not answer,
// with its build.
type PoolNoIdentitySupportError struct {
	Namespace, Pool string
	Tasks           []string
	OrkerID         string
	BuildID         string
	// Reason is why the Orker says it does not serve it, as it reports it.
	Reason string
	// Unanswered says the Orker polls the pool's channel and did not answer
	// on its own while another Orker of the pool did: not a verdict, but a
	// non-answer, which may pass.
	Unanswered bool
}

func (e *PoolNoIdentitySupportError) Error() string {
	if e.Unanswered {
		return fmt.Sprintf(
			"%s: pool %q (namespace %q, tasks: %s) is polled by Orker %q, which did not answer on its own channel, so whether it serves task identity is unknown: "+
				"submit again once it answers, or cordon it (docs/TASK_IDENTITY.md, \"Which Orkers serve it\")",
			ReasonPoolNoIdentitySupport, e.Pool, e.Namespace, strings.Join(e.Tasks, ", "), e.OrkerID)
	}
	return fmt.Sprintf(
		"%s: pool %q (namespace %q, tasks: %s) is served by Orker %q (build %q), which does not serve task identity (%s): "+
			"a run that holds an identity needs every Orker of every pool it runs a container on to (docs/TASK_IDENTITY.md, \"Which Orkers serve it\")",
		ReasonPoolNoIdentitySupport, e.Pool, e.Namespace, strings.Join(e.Tasks, ", "), e.OrkerID, e.BuildID, reasonOrUnsaid(e.Reason))
}

// CheckIdentitySupport refuses a run that holds an identity when an
// uncordoned Orker of any pool its planned definition runs a container on
// does not advertise identity_supported (providers.md §10): every task of
// such a run has its result recorded by the engine, not only its identity
// tasks. planned is a definition Plan returned, its tasks' pools resolved.
// It is asked of the run and of every child it plans.
//
// needs is, by grant, the provider each of the definition's grants is for. A
// pool a task runs on that names one of them is refused POOL_NO_PROVIDER when
// an Orker of it does not declare that provider; only the name and the type
// are compared, and one that declares it for another audience refuses the
// task at dispatch (PROVIDER_NOT_CONFIGURED).
//
// Where another Orker of the pool answers, an Orker that polls the pool's
// channel and does not answer on its own is refused too: it may be the one
// the task lands on. A pool none of whose Orkers answers, and a silent
// Orker whose pool cannot be told, are logged and not refused (AGENTS.md
// §7.2): nothing was measured, and an Orker that does not serve task
// identity refuses such a task at dispatch.
func (r *PoolResolver) CheckIdentitySupport(ctx context.Context, ns *orkstackv1.Namespace, planned *orkstackv1.Orkflow, needs map[string]ProviderNeed) error {
	tasksByPool := map[string][]string{}
	needing := map[string]map[ProviderNeed][]string{}
	var order []string
	for _, t := range planned.GetTasks() {
		if t.GetAwait() != nil || t.GetSleep() != nil || t.GetOrkflow() != nil {
			continue // runs no container
		}
		if _, seen := tasksByPool[t.GetPool()]; !seen {
			order = append(order, t.GetPool())
		}
		tasksByPool[t.GetPool()] = append(tasksByPool[t.GetPool()], t.GetId())
		for _, grant := range TaskGrants(t) {
			need, ok := needs[grant]
			if !ok {
				continue
			}
			if needing[t.GetPool()] == nil {
				needing[t.GetPool()] = map[ProviderNeed][]string{}
			}
			if tasks := needing[t.GetPool()][need]; !slices.Contains(tasks, t.GetId()) {
				needing[t.GetPool()][need] = append(tasks, t.GetId())
			}
		}
	}
	if r.Fleet == nil {
		if len(order) > 0 {
			r.logger().Warn("submit: no Orker inventory is wired, so whether the pools of a run that holds an identity serve it is unknown",
				"namespace", namespaceName(ns), "orkflow", planned.GetName(), "pools", strings.Join(order, ","))
		}
		return nil
	}
	census := newPoolCensus(r.Fleet)
	for _, pool := range order {
		answered := r.probeOrkers(ctx, census, capabilityProbe{
			namespace: namespaceName(ns), orkflow: planned.GetName(), pool: pool, tasks: tasksByPool[pool],
			carrying: "a run that holds an identity", question: "it serves task identity",
		})
		if old := lacking(answered, (*orkstackv1.DescribeOrkerResult).GetIdentitySupported); old != nil {
			return &PoolNoIdentitySupportError{Namespace: namespaceName(ns), Pool: pool, Tasks: tasksByPool[pool],
				OrkerID: old.GetOrkerId(), BuildID: old.GetBuildId(), Reason: old.GetIdentityUnsupportedReason()}
		}
		if err := lackingProvider(answered, needing[pool]); err != nil {
			err.Namespace, err.Pool = namespaceName(ns), pool
			return err
		}
		if len(answered) == 0 || census.unansweredCount() == 0 {
			continue
		}
		if silent := r.silentOrkerOf(ctx, census, ns, planned, pool); silent != "" {
			return &PoolNoIdentitySupportError{Namespace: namespaceName(ns), Pool: pool, Tasks: tasksByPool[pool],
				OrkerID: silent, Unanswered: true}
		}
	}
	return nil
}

// lackingProvider is the first of orkers that does not declare one of needs,
// with the tasks that need it, or nil. Needs are asked in name order, so a
// refusal is the same on every submit.
func lackingProvider(orkers []*orkstackv1.DescribeOrkerResult, needs map[ProviderNeed][]string) *PoolNoProviderError {
	ordered := slices.SortedFunc(maps.Keys(needs), func(a, b ProviderNeed) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Type, b.Type))
	})
	for _, need := range ordered {
		for _, o := range orkers {
			var info *orkstackv1.ProviderInfo
			for _, p := range o.GetProviders() {
				if p.GetName() == need.Name {
					info = p
				}
			}
			refuse := func(why string) *PoolNoProviderError {
				return &PoolNoProviderError{Tasks: needs[need], OrkerID: o.GetOrkerId(), BuildID: o.GetBuildId(),
					Provider: need.Name, Type: need.Type, Declared: info.GetType(), Why: why}
			}
			if info.GetType() != need.Type {
				return refuse("")
			}
			if need.Type != "image" {
				continue
			}
			if need.Image == "" {
				// Never asked as no image at all: that would pass any Orker.
				return refuse("this engine names no image for it")
			}
			if why := imageProviderUnrunnable(o, info, need.Image); why != "" {
				return refuse(why)
			}
		}
	}
	return nil
}

// imageProviderUnrunnable is why Orker o cannot run the provider image
// image as info declares it, "" when it can (provider-contract.md §8, §9):
// it runs that image, under a provider profile version this engine knows,
// on a host fit to run services.
func imageProviderUnrunnable(o *orkstackv1.DescribeOrkerResult, info *orkstackv1.ProviderInfo, image string) string {
	if info.GetImageDigest() != image {
		return fmt.Sprintf("it declares it as image %q, and this engine as %q", info.GetImageDigest(), image)
	}
	hosted, _ := eventsources.HostedProfileVersions(eventsources.ProfileProvider)
	if !slices.ContainsFunc(info.GetContracts(), func(v int32) bool { return slices.Contains(hosted, v) }) {
		return fmt.Sprintf("it runs it under provider profile versions %v, and this engine knows %v", info.GetContracts(), hosted)
	}
	host := o.GetServiceHost()
	if !slices.ContainsFunc(host.GetProfiles(), func(p *orkstackv1.ServiceProfileVersions) bool {
		return p.GetName() == eventsources.ProfileProvider
	}) {
		return "it does not host the provider profile"
	}
	if !host.GetFit() {
		return "it is not fit to host services: " + strings.Join(host.GetUnfit(), "; ")
	}
	return ""
}

// PoolPollers is a PoolProbe that also names who polls a channel, from the
// cluster's poller records. TemporalPoolProbe is one.
type PoolPollers interface {
	PollingOrkers(ctx context.Context, queue string) ([]OrkerPresence, error)
}

// silentOrkerOf is the first Orker, in identity order, that polls pool's
// channel and did not answer the census on its own, or "" when none can
// be told: the probe names no pollers, they could not be read (logged), or
// none of them is silent. A silent Orker that is busy polls nothing, so it
// is not found here; dispatch is its guard.
func (r *PoolResolver) silentOrkerOf(ctx context.Context, census *poolCensus, ns *orkstackv1.Namespace, planned *orkstackv1.Orkflow, pool string) string {
	pollers, ok := r.Probe.(PoolPollers)
	if !ok {
		r.logger().Warn("submit: an Orker did not answer, and this engine's pool probe cannot say who polls pool "+pool+
			", so it is not refused here; an Orker that does not serve task identity refuses such a task at dispatch",
			"namespace", namespaceName(ns), "orkflow", planned.GetName(), "pool", pool, "unanswered", census.unansweredCount())
		return ""
	}
	route, err := r.routeFor(pool)
	var polling []OrkerPresence
	if err == nil {
		polling, err = pollers.PollingOrkers(ctx, route.Queue)
	}
	if err != nil {
		r.logger().Warn("submit: an Orker did not answer, and whether it serves pool "+pool+" of a run that holds an identity could not be read",
			"namespace", namespaceName(ns), "orkflow", planned.GetName(), "pool", pool, "unanswered", census.unansweredCount(), "error", err)
		return ""
	}
	for _, p := range polling {
		if slices.Contains(census.unanswered, p.Identity) {
			return p.Identity
		}
	}
	r.logger().Warn("submit: an Orker did not answer, and none that did not polls pool "+pool+" of a run that holds an identity, so it is not refused here; "+
		"an Orker that does not serve task identity refuses such a task at dispatch",
		"namespace", namespaceName(ns), "orkflow", planned.GetName(), "pool", pool, "unanswered", census.unansweredCount(), "pollers", len(polling))
	return ""
}

// PollingOrkers is the Orkers polling one channel for task activities
// inside the freshness window, one per identity, in identity order: the
// default-mode read ObservePool makes, for the same reasons.
func (p *TemporalPoolProbe) PollingOrkers(ctx context.Context, queue string) ([]OrkerPresence, error) {
	probeCtx, cancel := context.WithTimeout(ctx, poolProbeTimeout)
	defer cancel()
	described, err := p.client.DescribeTaskQueue(probeCtx, queue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	if err != nil {
		return nil, fmt.Errorf("describe pool channel %q: %w", queue, err)
	}
	return livePollerRecords(activityDescription(described), p.now(), p.freshness()), nil
}

// reasonOrUnsaid is an Orker's reason, or what an Orker that predates it is
// said to have given.
func reasonOrUnsaid(r string) string {
	if r == "" {
		return "it gives no reason: it may predate task identity"
	}
	return fmt.Sprintf("it says %q", boundedOrkerText(r))
}

// boundedOrkerText is an Orker's own text as a refusal carries it.
func boundedOrkerText(s string) string {
	if len(s) <= maxOrkerReason {
		return s
	}
	cut := maxOrkerReason
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

var _ PoolPollers = (*TemporalPoolProbe)(nil)

// ReasonPoolNoPayloadEncryption refuses an encrypted run on a pool one of
// whose Orkers cannot run a task of an encrypted run (docs/REASONS.md).
const ReasonPoolNoPayloadEncryption = "POOL_NO_PAYLOAD_ENCRYPTION"

// PoolNoPayloadEncryptionError names the pool, its tasks, and the first of
// its Orkers that does not advertise payload_encryption_supported, or does
// not answer, with its build.
type PoolNoPayloadEncryptionError struct {
	Namespace, Pool string
	Tasks           []string
	OrkerID         string
	BuildID         string
	// Unanswered says the Orker polls the pool's channel and did not answer
	// on its own while another Orker of the pool did.
	Unanswered bool
}

func (e *PoolNoPayloadEncryptionError) Error() string {
	if e.Unanswered {
		return fmt.Sprintf(
			"%s: pool %q (namespace %q, tasks: %s) is polled by Orker %q, which did not answer on its own channel, so whether it can run a task of an encrypted run is unknown: "+
				"submit again once it answers, or cordon it (docs/PAYLOAD_ENCRYPTION.md)",
			ReasonPoolNoPayloadEncryption, e.Pool, e.Namespace, strings.Join(e.Tasks, ", "), e.OrkerID)
	}
	return fmt.Sprintf(
		"%s: pool %q (namespace %q, tasks: %s) is served by Orker %q (build %q), which cannot run a task of an encrypted run: "+
			"an encrypted run needs every Orker of every pool it runs a container on to get its key from an engine (docs/PAYLOAD_ENCRYPTION.md)",
		ReasonPoolNoPayloadEncryption, e.Pool, e.Namespace, strings.Join(e.Tasks, ", "), e.OrkerID, e.BuildID)
}

// CheckPayloadEncryptionSupport refuses an encrypted run when an uncordoned
// Orker of any pool its planned definition runs a container on does not
// advertise payload_encryption_supported, as CheckIdentitySupport does for
// task identity: an Orker that polls such a pool and does not answer while
// another does is refused too, and a pool none of whose Orkers answers is
// logged, not refused (AGENTS.md §7.2). It is asked of the run and of every
// child it plans.
func (r *PoolResolver) CheckPayloadEncryptionSupport(ctx context.Context, ns *orkstackv1.Namespace, planned *orkstackv1.Orkflow) error {
	tasksByPool := map[string][]string{}
	var order []string
	for _, t := range planned.GetTasks() {
		if t.GetAwait() != nil || t.GetSleep() != nil || t.GetOrkflow() != nil {
			continue // runs no container
		}
		if _, seen := tasksByPool[t.GetPool()]; !seen {
			order = append(order, t.GetPool())
		}
		tasksByPool[t.GetPool()] = append(tasksByPool[t.GetPool()], t.GetId())
	}
	if r.Fleet == nil {
		if len(order) > 0 {
			r.logger().Warn("submit: no Orker inventory is wired, so whether the pools of an encrypted run can run it is unknown",
				"namespace", namespaceName(ns), "orkflow", planned.GetName(), "pools", strings.Join(order, ","))
		}
		return nil
	}
	census := newPoolCensus(r.Fleet)
	for _, pool := range order {
		answered := r.probeOrkers(ctx, census, capabilityProbe{
			namespace: namespaceName(ns), orkflow: planned.GetName(), pool: pool, tasks: tasksByPool[pool],
			carrying: "an encrypted run", question: "it can run a task of an encrypted run",
		})
		if old := lacking(answered, (*orkstackv1.DescribeOrkerResult).GetPayloadEncryptionSupported); old != nil {
			return &PoolNoPayloadEncryptionError{Namespace: namespaceName(ns), Pool: pool, Tasks: tasksByPool[pool],
				OrkerID: old.GetOrkerId(), BuildID: old.GetBuildId()}
		}
		if len(answered) == 0 || census.unansweredCount() == 0 {
			continue
		}
		if silent := r.silentOrkerOf(ctx, census, ns, planned, pool); silent != "" {
			return &PoolNoPayloadEncryptionError{Namespace: namespaceName(ns), Pool: pool, Tasks: tasksByPool[pool],
				OrkerID: silent, Unanswered: true}
		}
	}
	return nil
}
