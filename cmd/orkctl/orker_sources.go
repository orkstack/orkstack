package main

import (
	"fmt"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// hostedSource is one event source as a cordon's check reads it: how many
// of its instances the Orker hosts, and how many wait for a host.
type hostedSource struct {
	Namespace, Name string
	Pool            string
	Delivery        orkstackv1.DeliveryClass
	OnHost, Waiting int32
}

// evictionRefusal is why a cordon or drain of the Orker id is refused
// without --force, "" where it is not: its instances would have no room on
// the pool's other fit source hosts, less the instances already waiting for
// a host there. It reads slots, not the hosts' cpu and memory, so a refusal
// is certain and an acceptance is not a promise.
func evictionRefusal(id string, rows []*orkstackv1.Orker, sources []hostedSource, sourcesErr error) string {
	var self *orkstackv1.Orker
	for _, r := range rows {
		if r.GetOrkerId() == id {
			self = r
		}
	}
	if self == nil || self.GetUnavailableReason() != "" {
		return fmt.Sprintf("%s did not answer, so whether it hosts event-source instances that would have nowhere to run cannot be told. "+
			"Pass --force to go on.", id)
	}
	hosted := self.GetServiceHost().GetInstances()
	if hosted <= 0 {
		return ""
	}
	if sourcesErr != nil {
		return fmt.Sprintf("%s hosts %s, and whether other sources already wait for a host on pool %q could not be read (%s). Pass --force to go on.",
			id, orkerPlural(int(hosted), "event-source instance", "event-source instances"), self.GetPool(), terminalSafe(sourcesErr.Error()))
	}
	pool := self.GetPool()
	var free, waiting int32
	for _, r := range rows {
		sh := r.GetServiceHost()
		if r.GetOrkerId() == id || r.GetPool() != pool || !sh.GetFit() || r.GetCordoned() || r.GetUnavailableReason() != "" {
			continue
		}
		free += max(sh.GetMaxInstances()-sh.GetInstances(), 0)
	}
	var names []string
	for _, s := range sources {
		if s.Pool == "" || s.Pool == pool {
			waiting += s.Waiting
		}
		if s.OnHost > 0 {
			names = append(names, fmt.Sprintf("%s/%s (%s)", terminalSafe(s.Namespace), terminalSafe(s.Name), deliveryLabel(s.Delivery)))
		}
	}
	if free-waiting >= hosted {
		return ""
	}
	which := "these sources would wait: " + strings.Join(names, ", ")
	switch {
	case sourcesErr != nil:
		which = "which sources could not be listed: " + terminalSafe(sourcesErr.Error())
	case len(names) == 0:
		which = "which sources could not be told"
	}
	return fmt.Sprintf("%s hosts %s, and the pool %q's other fit source hosts have %d free (%s already wait%s for a host there), so its instances would have nowhere to run; %s. "+
		"Pass --force to go on; a refusal here is certain, and an acceptance is not a promise.",
		id, orkerPlural(int(hosted), "event-source instance", "event-source instances"), pool, free,
		orkerPlural(int(waiting), "instance", "instances"), map[bool]string{true: "s"}[waiting == 1], which)
}

// readHostedSources reads every source's status the caller may read: which
// have an instance on the Orker id, and how many instances of each wait for
// a host.
func readHostedSources(cmd *cobra.Command, g *globalFlags, id string) ([]hostedSource, error) {
	ctx, cancel := g.unaryContext(cmd)
	defer cancel()
	nss, err := g.namespaceClient().ListNamespaces(ctx, connect.NewRequest(&orkstackv1.ListNamespacesRequest{}))
	if err != nil {
		return nil, err
	}
	names := []string{"default"}
	for _, ns := range nss.Msg.GetNamespaces() {
		if ns.GetName() != "default" {
			names = append(names, ns.GetName())
		}
	}
	var out []hostedSource
	for _, ns := range names {
		list, err := g.eventSourceClient().ListEventSources(ctx, connect.NewRequest(&orkstackv1.ListEventSourcesRequest{Namespace: ns}))
		if err != nil {
			return nil, err
		}
		for _, src := range list.Msg.GetEventSources() {
			got, err := g.eventSourceClient().GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Namespace: ns, Name: src.GetName()}))
			if err != nil {
				return nil, err
			}
			h := hostedSource{Namespace: ns, Name: src.GetName(), Pool: src.GetPool(), Delivery: got.Msg.GetStatus().GetDelivery()}
			for _, i := range got.Msg.GetStatus().GetInstances() {
				switch {
				case i.GetOrkerId() == id:
					h.OnHost++
				case i.GetOrkerId() == "" && i.GetState() == orkstackv1.InstanceState_INSTANCE_STATE_STARTING:
					h.Waiting++
				}
			}
			out = append(out, h)
		}
	}
	return out, nil
}

// checkEviction refuses a cordon or drain of a source host whose instances
// would have nowhere to go, unless force. row is the Orker's own row where
// the caller has it; the fleet and the sources are read only for a host
// that hosts instances.
func checkEviction(cmd *cobra.Command, g *globalFlags, id string, force bool, row *orkstackv1.Orker) error {
	if force {
		return nil
	}
	if row == nil {
		ctx, cancel := g.unaryContext(cmd)
		one, err := g.activityClient().ListOrkers(ctx, connect.NewRequest(oneOrker(id)))
		cancel()
		if err != nil {
			return rpcError("list orkers", err)
		}
		if len(one.Msg.GetOrkers()) > 0 {
			row = one.Msg.GetOrkers()[0]
		}
	}
	if row.GetUnavailableReason() == "" && row.GetServiceHost().GetInstances() <= 0 {
		return nil
	}
	ctx, cancel := g.unaryContext(cmd)
	fleet, err := g.activityClient().ListOrkers(ctx, connect.NewRequest(&orkstackv1.ListOrkersRequest{Filters: []*orkstackv1.FieldFilter{
		equalsFilter("pool", row.GetPool())}}))
	cancel()
	if err != nil {
		return rpcError("list orkers", err)
	}
	sources, err := readHostedSources(cmd, g, id)
	if why := evictionRefusal(id, fleet.Msg.GetOrkers(), sources, err); why != "" {
		return fmt.Errorf("%s", why)
	}
	return nil
}
