package orker

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/quantity"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The settings of an Orker that hosts event sources and other services
// (docs/DEPLOY.md §1; docs/ORKER_SERVICE_CONTRACT.md). Every Orker of a
// pool has the same values.
const (
	SourceHostMaxInstancesVar      = "ORK_ORKER_EVENT_SOURCE_MAX_INSTANCES"
	SourceHostMaxRequestCPUVar     = "ORK_ORKER_EVENT_SOURCE_MAX_REQUEST_CPU"
	SourceHostMaxRequestMemoryVar  = "ORK_ORKER_EVENT_SOURCE_MAX_REQUEST_MEMORY"
	SourceHostSpoolBytesVar        = "ORK_ORKER_EVENT_SOURCE_SPOOL_BYTES"
	SourceHostConfirmWaitMaxVar    = "ORK_ORKER_EVENT_SOURCE_CONFIRM_WAIT_MAX"
	SourceHostParseBytesVar        = "ORK_ORKER_EVENT_SOURCE_PARSE_BYTES"
	SourceHostLogBytesPerHourVar   = "ORK_ORKER_EVENT_SOURCE_LOG_BYTES_PER_HOUR"
	ServicesAllowMetadataReachVar  = "ORK_ORKER_SERVICES_ALLOW_METADATA_REACH"
	ServicesAllowOpenClusterVar    = "ORK_ORKER_SERVICES_ALLOW_OPEN_CLUSTER"
	ServicesAllowContainerReachVar = "ORK_ORKER_SERVICES_ALLOW_CONTAINER_REACH"
	ServicesProbeAddressesVar      = "ORK_ORKER_SERVICES_PROBE_ADDRESSES"
	ServicesProbeImageVar          = "ORK_ORKER_SERVICES_PROBE_IMAGE"
)

// Their defaults.
const (
	// DefaultSourceHostMaxInstances is taken only where it can be hosted
	// (SourceHostSettings.Defaulted): an Orker with no engine to call, or no
	// room for an instance in its declared capacity, hosts none and says why
	// rather than refusing to boot.
	DefaultSourceHostMaxInstances     = 2
	DefaultSourceHostMaxRequestCPU    = "500m"
	DefaultSourceHostMaxRequestMemory = "256Mi"
	DefaultSourceHostSpoolBytes       = 64 << 20
	DefaultSourceHostConfirmWaitMax   = 15 * time.Minute
	DefaultSourceHostParseBytes       = 64 << 20
	DefaultSourceHostLogBytesPerHour  = 4 << 20
)

// SourceHostSettings are an Orker's event-source and service settings.
type SourceHostSettings struct {
	MaxInstances        int
	MaxRequestCPU       string
	MaxRequestMemory    string
	SpoolBytes          int64
	ConfirmWaitMax      time.Duration
	ParseBytes          int64
	LogBytesPerHour     int64
	AllowMetadataReach  bool
	AllowOpenCluster    bool
	AllowContainerReach bool
	ProbeAddresses      []string
	ProbeImage          string
	// EngineURL is orker.engine.url, which a source host calls.
	EngineURL string
	// Defaulted is an Orker that did not set orker.event_sources.max_instances:
	// it hosts the default only where it can, and otherwise none, saying why
	// in NotHosting, so the default never breaks a boot.
	Defaulted bool
	// NotHosting is why a defaulted Orker hosts no event source; empty where
	// it hosts, or was told 0.
	NotHosting string
}

// HostsSources reports an Orker configured to host event-source instances.
func (s SourceHostSettings) HostsSources() bool { return s.MaxInstances > 0 }

// ceiling is the largest instance this Orker hosts, as the ledger counts it.
func (s SourceHostSettings) ceiling() (amount, error) {
	cpu, err := quantity.CPU(s.MaxRequestCPU)
	if err != nil {
		return amount{}, fmt.Errorf("%s=%q: %w", SourceHostMaxRequestCPUVar, s.MaxRequestCPU, err)
	}
	memory, err := quantity.Memory(s.MaxRequestMemory)
	if err != nil {
		return amount{}, fmt.Errorf("%s=%q: %w", SourceHostMaxRequestMemoryVar, s.MaxRequestMemory, err)
	}
	return amountOf(cpu, int64(memory)), nil
}

// instanceResources is what an instance asks for: its source's request, and
// this source host's largest instance (the pool's most, which every Orker of
// the pool shares) for whichever of cpu and memory the source leaves unset.
// Its capacity ledger reserves that same most for an unset request
// (admitInstance), so what is checked, reserved and limited is one amount.
func (s SourceHostSettings) instanceResources(asked eventsources.SpecResources) eventsources.SpecResources {
	if asked.CPU == "" {
		asked.CPU = s.MaxRequestCPU
	}
	if asked.Memory == "" {
		asked.Memory = s.MaxRequestMemory
	}
	return asked
}

// SourceHostSettingsFromEnv reads the settings, each refused with its own
// name when it cannot be read. engineURL is orker.engine.url: a source host
// needs an engine to call, and refuses to boot without one, naming both.
func SourceHostSettingsFromEnv(getenv func(string) string, engineURL string) (SourceHostSettings, error) {
	s := SourceHostSettings{
		MaxInstances: DefaultSourceHostMaxInstances, MaxRequestCPU: DefaultSourceHostMaxRequestCPU,
		MaxRequestMemory: DefaultSourceHostMaxRequestMemory, SpoolBytes: DefaultSourceHostSpoolBytes,
		ConfirmWaitMax: DefaultSourceHostConfirmWaitMax, ParseBytes: DefaultSourceHostParseBytes,
		LogBytesPerHour: DefaultSourceHostLogBytesPerHour, EngineURL: strings.TrimSpace(engineURL),
	}
	var errs []error
	intVar := func(name string, into *int64, min int64) {
		if v := strings.TrimSpace(getenv(name)); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < min {
				errs = append(errs, fmt.Errorf("%s=%q: want a whole number of at least %d", name, v, min))
				return
			}
			*into = n
		}
	}
	boolVar := func(name string, into *bool) {
		if v := strings.TrimSpace(getenv(name)); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s=%q: want true or false", name, v))
				return
			}
			*into = b
		}
	}
	var maxInstances int64 = DefaultSourceHostMaxInstances
	s.Defaulted = strings.TrimSpace(getenv(SourceHostMaxInstancesVar)) == ""
	intVar(SourceHostMaxInstancesVar, &maxInstances, 0)
	s.MaxInstances = int(maxInstances)
	intVar(SourceHostSpoolBytesVar, &s.SpoolBytes, 1<<20)
	intVar(SourceHostParseBytesVar, &s.ParseBytes, 1<<20)
	intVar(SourceHostLogBytesPerHourVar, &s.LogBytesPerHour, 0)
	if v := strings.TrimSpace(getenv(SourceHostMaxRequestCPUVar)); v != "" {
		s.MaxRequestCPU = v
	}
	if v := strings.TrimSpace(getenv(SourceHostMaxRequestMemoryVar)); v != "" {
		s.MaxRequestMemory = v
	}
	if n, err := quantity.ParseCPU(s.MaxRequestCPU); err != nil || n <= 0 {
		errs = append(errs, fmt.Errorf("%s=%q: want a positive cpu quantity", SourceHostMaxRequestCPUVar, s.MaxRequestCPU))
	}
	if n, err := quantity.ParseMemory(s.MaxRequestMemory); err != nil || n <= 0 {
		errs = append(errs, fmt.Errorf("%s=%q: want a positive memory quantity", SourceHostMaxRequestMemoryVar, s.MaxRequestMemory))
	}
	if v := strings.TrimSpace(getenv(SourceHostConfirmWaitMaxVar)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s=%q: want a positive duration", SourceHostConfirmWaitMaxVar, v))
		} else {
			s.ConfirmWaitMax = d
		}
	}
	boolVar(ServicesAllowMetadataReachVar, &s.AllowMetadataReach)
	boolVar(ServicesAllowOpenClusterVar, &s.AllowOpenCluster)
	boolVar(ServicesAllowContainerReachVar, &s.AllowContainerReach)
	for _, a := range strings.Split(getenv(ServicesProbeAddressesVar), ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		host, port, err := net.SplitHostPort(a)
		n, perr := strconv.Atoi(port)
		if err != nil || host == "" || perr != nil || strconv.Itoa(n) != port || n < 1 || n > 65535 || strings.ContainsAny(a, ", ") {
			errs = append(errs, fmt.Errorf("%s: %q is not host:port, with a port of 1 to 65535", ServicesProbeAddressesVar, a))
			continue
		}
		s.ProbeAddresses = append(s.ProbeAddresses, a)
	}
	if v := strings.TrimSpace(getenv(ServicesProbeImageVar)); v != "" {
		if !strings.Contains(v, "@sha256:") {
			errs = append(errs, fmt.Errorf("%s=%q: a mirrored probe image is named by its digest", ServicesProbeImageVar, v))
		} else {
			s.ProbeImage = v
		}
	}
	if s.HostsSources() && s.Defaulted && s.EngineURL == "" {
		s.MaxInstances = 0
		s.NotHosting = fmt.Sprintf("%s is empty, so there is no engine to call for a message; set it to host the default %d instances, or set %s=0 to say none",
			EngineURLVar, DefaultSourceHostMaxInstances, SourceHostMaxInstancesVar)
	}
	if s.HostsSources() && s.EngineURL == "" {
		errs = append(errs, fmt.Errorf("%s is %d but %s is empty: a source host calls the engine for every message",
			SourceHostMaxInstancesVar, s.MaxInstances, EngineURLVar))
	}
	return s, errors.Join(errs...)
}

// FitDefault is these settings for an Orker declaring capacityCPU and
// capacityMemory under policy: a defaulted source host whose largest instance
// does not fit beside the per-task cap within that capacity hosts none, saying
// why. Explicit settings are returned as they are, for Boot to refuse as it
// always has, and so is a capacity or cap that cannot be read, which Boot
// refuses on its own.
func (s SourceHostSettings) FitDefault(policy SecurityPolicy, capacityCPU, capacityMemory string) SourceHostSettings {
	if !s.Defaulted || !s.HostsSources() {
		return s
	}
	opts := Options{CapacityCPU: capacityCPU, CapacityMemory: capacityMemory, TaskQueue: "tasks", SourceQueue: "sources"}
	if _, err := newCapacityFor(policy, opts, 1); err != nil {
		return s
	}
	opts.SourceHost = s
	if _, err := newCapacityFor(policy, opts, 1); err != nil {
		s.MaxInstances = 0
		s.NotHosting = fmt.Sprintf("%v; or set %s=0 to say none", err, SourceHostMaxInstancesVar)
	}
	return s
}

// LogNotHosting says, once at boot, why a defaulted Orker hosts no event
// source. An Orker that hosts, or was told 0, says nothing.
func (s SourceHostSettings) LogNotHosting(logger *slog.Logger) {
	if s.NotHosting == "" {
		return
	}
	logger.Info("this Orker hosts no event source: "+s.NotHosting, "setting", "orker.event_sources.max_instances", "env", SourceHostMaxInstancesVar)
}

// LogAllowances says, at warn, each services allowance its operator accepted:
// what a probe would otherwise refuse this Orker hosting services for. It is
// said at every boot, so an allowance left on is never quiet (docs/DEPLOY.md
// §1).
func (s SourceHostSettings) LogAllowances(logger *slog.Logger) {
	for _, a := range []struct {
		on        bool
		key, env  string
		accepting string
	}{
		{s.AllowMetadataReach, "orker.services.allow_metadata_reach", ServicesAllowMetadataReachVar,
			"a container on a service network may reach an instance-metadata endpoint"},
		{s.AllowOpenCluster, "orker.services.allow_open_cluster", ServicesAllowOpenClusterVar,
			"the cluster serves a container on a service network that presents no credential: any tenant's long-lived container could act as any worker of the deployment; for a trial deployment only"},
		{s.AllowContainerReach, "orker.services.allow_container_reach", ServicesAllowContainerReachVar,
			"a container on a service network may reach a container on another service's network or the runtime's default one; for a host with one tenant"},
	} {
		if a.on {
			logger.Warn("services allowance accepted: "+a.accepting, "setting", a.key, "env", a.env)
		}
	}
}
