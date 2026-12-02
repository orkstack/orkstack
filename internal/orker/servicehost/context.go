package servicehost

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The paths a service sees (14 §3).
const (
	PathConfig  = "/orkstack/input/config.json"
	PathSecrets = "/orkstack/input/secrets"
	PathAsk     = "/orkstack/service/ask"
	PathAnswer  = "/orkstack/service/answer"
	// PathState is the provider profile's third mount (provider-contract.md
	// D1): a session's state, kept between its operations.
	PathState = "/orkstack/service/state"
)

// ProfileProvider is the provider profile's name, as its labels and
// service.json write it.
const ProfileProvider = eventsources.ProfileProvider

// HostContracts and HostProfiles are the versions of the contract and of
// the event-source profile this Orker hosts. A per-operation profile's
// versions are read from eventsources.HostedProfileVersions, the one closed
// set.
var (
	HostContracts = []int32{1}
	HostProfiles  = []int32{1}
)

// Context is input/service.json (14 §3.2, 06 §3): the service's context,
// sealed before the container starts. A standing service names its
// instance; a per-operation one has none and names its owner in its
// profile's block instead (provider-contract.md D3).
type Context struct {
	SchemaVersion int                 `json:"schemaVersion"`
	Contract      int32               `json:"contract"`
	Profile       ContextProfile      `json:"profile"`
	Deployment    string              `json:"deployment"`
	Namespace     string              `json:"namespace,omitzero"`
	Instance      *ContextInstance    `json:"instance,omitzero"`
	Lanes         int32               `json:"lanes"`
	EventSource   *ContextEventSource `json:"eventSource,omitzero"`
	// Limits are the profile's numbers, written as they are: each profile
	// has its own (eventsources.SpecLimits for a source).
	Limits   any              `json:"limits"`
	Paths    ContextPaths     `json:"paths"`
	Provider *ContextProvider `json:"provider,omitzero"`
}

// ContextProfile names the profile and its version the container runs
// under.
type ContextProfile struct {
	Name    string `json:"name"`
	Version int32  `json:"version"`
}

// ContextInstance is which instance this container is: key is the same on
// every start of the instance, run different for every start of any
// container.
type ContextInstance struct {
	Index int    `json:"index"`
	Of    int    `json:"of"`
	Key   string `json:"key"`
	Run   string `json:"run"`
}

// ContextEventSource is the event-source profile's block.
type ContextEventSource struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Key      string `json:"key"`
	Delivery string `json:"delivery"`
}

// ContextPaths are where the container finds its files. A provider's
// operation has no secrets directory (its material travels in the
// exchange's own files) and has the state mount.
type ContextPaths struct {
	Config  string `json:"config"`
	Secrets string `json:"secrets,omitzero"`
	Ask     string `json:"ask"`
	Answer  string `json:"answer"`
	State   string `json:"state,omitzero"`
}

// ContextProvider is the provider profile's block (provider-contract.md
// §5.1): the provider, the attempt it serves, and the session's count.
type ContextProvider struct {
	Name     string         `json:"name"`
	Audience string         `json:"audience"`
	Attempt  ContextAttempt `json:"attempt"`
	Session  ContextSession `json:"session"`
}

// ContextAttempt names the one attempt an operation serves. Item is a
// fan-out item's index, null for a task that is not one.
type ContextAttempt struct {
	RunID   string `json:"runId"`
	Task    string `json:"task"`
	Item    *int   `json:"item"`
	Attempt int    `json:"attempt"`
}

// ContextSession counts a session's operations from 1; RetryOf names an
// earlier operation that ended with no answer and that this one repeats.
type ContextSession struct {
	Operation int `json:"operation"`
	RetryOf   int `json:"retryOf,omitzero"`
}

// Highest is the highest version both sides have, false when none.
func Highest(image, host []int32) (int32, bool) {
	best, found := int32(0), false
	for _, v := range image {
		if slices.Contains(host, v) && (!found || v > best) {
			best, found = v, true
		}
	}
	return best, found
}

// BuildContext is the service.json of one start of one instance of the
// event source spec describes: index of of instances in deployment, run
// naming this start.
func BuildContext(spec eventsources.ServiceSpec, deployment string, index, of int, run string) (Context, error) {
	contract, ok := Highest(spec.Contracts, HostContracts)
	if !ok {
		return Context{}, fmt.Errorf("%s: the image implements contract %v; this Orker hosts %v", eventsources.ReasonServiceContractUnknown, spec.Contracts, HostContracts)
	}
	profile, ok := Highest(spec.Profiles, HostProfiles)
	if !ok {
		return Context{}, fmt.Errorf("%s: the image implements %s %v; this Orker hosts %v", eventsources.ReasonServiceProfileUnknown, eventsources.ProfileEventSource, spec.Profiles, HostProfiles)
	}
	switch {
	case deployment == "":
		return Context{}, errors.New("servicehost: a service's context names its deployment")
	case of < 1 || index < 0 || index >= of:
		return Context{}, fmt.Errorf("servicehost: instance %d of %d", index, of)
	case run == "":
		return Context{}, errors.New("servicehost: a start's run is required")
	case spec.Concurrency < 1:
		return Context{}, fmt.Errorf("servicehost: %d lanes", spec.Concurrency)
	}
	sourceKey := deployment + "/" + spec.Source.Namespace + "/" + spec.Source.Name
	return Context{
		SchemaVersion: SchemaVersion,
		Contract:      contract,
		Profile:       ContextProfile{Name: eventsources.ProfileEventSource, Version: profile},
		Deployment:    deployment,
		Namespace:     spec.Source.Namespace,
		Instance:      &ContextInstance{Index: index, Of: of, Key: sourceKey + "/" + strconv.Itoa(index), Run: run},
		Lanes:         spec.Concurrency,
		EventSource:   &ContextEventSource{ID: spec.Source.ID, Name: spec.Source.Name, Key: sourceKey, Delivery: spec.Delivery},
		Limits:        spec.Limits,
		Paths:         ContextPaths{Config: PathConfig, Secrets: PathSecrets, Ask: PathAsk, Answer: PathAnswer},
	}, nil
}

// Operation is what a per-operation profile supplies for one operation's
// service.json, as plain values (14 §12): the image's versions, the
// profile, where it runs, the profile's limits and its block. The versions
// of the profile this Orker hosts are the family's closed set, never the
// caller's.
type Operation struct {
	Contracts  []int32
	Profiles   []int32
	Profile    string
	Deployment string
	Namespace  string
	Limits     any
	// State: the profile has the state mount (provider-contract.md D1).
	State    bool
	Provider *ContextProvider
}

// BuildOperationContext is the service.json of one operation's container:
// one lane, no instance.
func BuildOperationContext(op Operation) (Context, error) {
	contract, ok := Highest(op.Contracts, HostContracts)
	if !ok {
		return Context{}, fmt.Errorf("%s: the image implements contract %v; this Orker hosts %v", eventsources.ReasonServiceContractUnknown, op.Contracts, HostContracts)
	}
	if op.Profile != ProfileProvider {
		return Context{}, fmt.Errorf("%s: %q is not a per-operation profile this Orker hosts", eventsources.ReasonServiceProfileUnknown, op.Profile)
	}
	hosted, _ := eventsources.HostedProfileVersions(op.Profile)
	profile, ok := Highest(op.Profiles, hosted)
	if !ok {
		return Context{}, fmt.Errorf("%s: the image implements %s %v; this Orker hosts %v", eventsources.ReasonServiceProfileUnknown, op.Profile, op.Profiles, hosted)
	}
	switch {
	case op.Deployment == "":
		return Context{}, errors.New("servicehost: an operation's context names its deployment")
	case op.Namespace == "":
		return Context{}, errors.New("servicehost: an operation serves one namespace, which its context names")
	case isNil(op.Limits):
		return Context{}, errors.New("servicehost: an operation's context carries its profile's limits")
	case op.Provider == nil:
		return Context{}, errors.New("servicehost: an operation's context carries its provider block")
	case op.Provider.Name == "" || op.Provider.Audience == "":
		return Context{}, errors.New("servicehost: the provider block names the provider and its audience")
	case op.Provider.Attempt.RunID == "" || op.Provider.Attempt.Task == "":
		return Context{}, errors.New("servicehost: the provider block names the attempt's run and task")
	case op.Provider.Attempt.Item != nil && *op.Provider.Attempt.Item < 0:
		return Context{}, fmt.Errorf("servicehost: fan-out item %d", *op.Provider.Attempt.Item)
	case op.Provider.Session.Operation < 1:
		return Context{}, fmt.Errorf("servicehost: session operation %d; a session counts from 1", op.Provider.Session.Operation)
	case op.Provider.Session.RetryOf < 0 || op.Provider.Session.RetryOf >= op.Provider.Session.Operation:
		return Context{}, fmt.Errorf("servicehost: retryOf %d names no earlier operation of %d", op.Provider.Session.RetryOf, op.Provider.Session.Operation)
	case op.Provider.Attempt.Attempt < 1:
		return Context{}, fmt.Errorf("servicehost: attempt number %d; attempts count from 1", op.Provider.Attempt.Attempt)
	}
	paths := ContextPaths{Config: PathConfig, Ask: PathAsk, Answer: PathAnswer}
	if op.State {
		paths.State = PathState
	}
	return Context{
		SchemaVersion: SchemaVersion,
		Contract:      contract,
		Profile:       ContextProfile{Name: op.Profile, Version: profile},
		Deployment:    op.Deployment,
		Namespace:     op.Namespace,
		Lanes:         1,
		Limits:        op.Limits,
		Paths:         paths,
		Provider:      op.Provider,
	}, nil
}

// isNil reports a nil value, or a nil pointer, map or slice held in an
// interface, which would be written as null.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		return r.IsNil()
	}
	return false
}
