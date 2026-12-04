package sourcestack

import (
	"fmt"
	"strconv"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The settings a stack starts its engines and source hosts with, and the
// documents its callers create. The package's unit test parses each with the
// parsers ork and orker run at boot and the engine's own document parsers, so
// a value one refuses fails in the unit gate, never in an integration run.

// Reconcile is the engines' reconcile interval: the shortest the setting
// takes (eventsources.EnvReconcile).
const Reconcile = "15s"

// EngineEnv is an engine's event-source settings.
func EngineEnv() []string {
	return []string{
		eventsources.EnvEnabled + "=true",
		eventsources.EnvReconcile + "=" + Reconcile,
	}
}

// OrkerEnv is a source host's settings: its instance capacity, its reach
// probe's image (this build's orker image, by digest), and the two reach
// findings a development host shows and an operator accepts in so many words:
// a cluster that asks no credential, and a host firewall that is not the
// caller's.
func OrkerEnv(maxInstances int, probeImage string) []string {
	return []string{
		orker.SourceHostMaxInstancesVar + "=" + strconv.Itoa(maxInstances),
		orker.ServicesProbeImageVar + "=" + probeImage,
		orker.ServicesAllowOpenClusterVar + "=true",
		orker.ServicesAllowContainerReachVar + "=true",
	}
}

// EchoOrkflowYAML is Orkflow name: one task that prints and succeeds.
func EchoOrkflowYAML(name string) string {
	return fmt.Sprintf(`apiVersion: orkstack/v1
kind: Orkflow
name: %s
description: started by an event source.
tasks:
  - id: echo
    uses: shell
    with:
      op: exec
      command: ["sh", "-c", "echo a message arrived"]
`, name)
}

// OrderOrkflowYAML is on-order: a required order input, mapped from a
// message, so that a message without one is rejected MESSAGE_FIELD_MISSING.
const OrderOrkflowYAML = `apiVersion: orkstack/v1
kind: Orkflow
name: on-order
description: an order, mapped from a message.
inputs:
  order:
    type: string
    required: true
tasks:
  - id: echo
    uses: shell
    with:
      op: exec
      command: ["echo", "order", "{{ .inputs.order }}"]
`

// MappedSourceKeys is a source's keys that accept a created order and fill
// on-order's input from it.
const MappedSourceKeys = `instances: 1
format: json
match:
  - pointer: /kind
    equals: created
map:
  order:
    pointer: /id
`

// SourceDocYAML is the kind: EventSource document of source name, bound to
// orkflow and running image, with more as further top-level keys.
func SourceDocYAML(name, orkflow, image, more string) string {
	return fmt.Sprintf("apiVersion: orkstack/v1\nkind: EventSource\nname: %s\norkflow: %s\nuses: %s\n%s", name, orkflow, image, more)
}

// BehaviourKeys is a source's keys for n instances of the Bash fixture with
// behaviours (SOURCE_FIXTURE_BEHAVIOUR, a comma list), through its env.
func BehaviourKeys(n int, behaviours string) string {
	return fmt.Sprintf("instances: %d\nenv:\n  SOURCE_FIXTURE_BEHAVIOUR: %q\n", n, behaviours)
}

// PoolKeys is a source's keys for n instances on pool.
func PoolKeys(n int, pool string) string {
	return fmt.Sprintf("instances: %d\npool: %s\n", n, pool)
}
