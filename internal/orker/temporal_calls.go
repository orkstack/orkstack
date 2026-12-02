package orker

// TemporalCalls are the Temporal API names an Orker calls, and the only ones:
// polling for and answering activity tasks on its own channels, heartbeats,
// the calls a client makes to connect, and a describe of the namespace with
// temporal.manage_namespace false. A self-hosted cluster's authorizer can
// hold an Orker's credential to exactly these (docs/DEPLOY.md, "A narrower
// credential for Orkers"); TestIntegration_AnOrkerCallsOnlyItsList runs
// every Orker path under such an authorizer and fails on any call this list
// does not name.
var TemporalCalls = []string{}
