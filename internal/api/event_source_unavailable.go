package api

import "github.com/orkstack/orkstack/pkg/eventsources"

// sourcePrereqs are what event sources need of a deployment: the feature,
// a release, authentication, and for a source that declares identities, an
// issuer whose settings allow an instance's token (identity says why not).
type sourcePrereqs struct {
	enabled   bool
	buildID   string
	enforcing bool
	identity  string
}

// sourcePrereqs are this engine's.
func (s *Service) sourcePrereqs() sourcePrereqs {
	return sourcePrereqs{enabled: s.eventSourceSettings.Enabled, buildID: s.system.BuildID,
		enforcing: s.enforcingAuth(), identity: s.sourceIdentityUnavailable}
}

// unavailable says why this deployment's sources cannot run, by the first
// prerequisite it lacks, or "" when they can. Nothing runs until a source
// is created, so none of them stops the engine from booting.
func (p sourcePrereqs) unavailable() (reason, message string) {
	switch {
	case !p.enabled:
		return eventsources.ReasonDisabled, "event sources are off on this deployment (event_sources.enabled)"
	case p.buildID == "":
		return eventsources.ReasonRequireVersioning,
			"this deployment does not run as a release, which event sources need (ORK_BUILD_ID on ork and orker, then orkctl release promote)"
	case !p.enforcing:
		return eventsources.ReasonRequireAuthentication,
			"no source's instance runs until the deployment enforces authentication (auth.mode: enforce)"
	case p.identity != "":
		return eventsources.ReasonSourceIdentityUnavailable, "sources that declare identities cannot run here: " + p.identity
	}
	return "", ""
}
