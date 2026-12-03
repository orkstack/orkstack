package orker

import (
	"os"
	"strconv"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/provider/image"
)

// LocalImageProviders runs provider images on this host with the Orker's
// own runner and no deployment, for `orkctl service test --profile
// provider`. It has no reach probe: the tool runs an image with network
// none unless it is asked otherwise, and says so.
type LocalImageProviders struct {
	a *Activities
	r *imageRunner
}

// NewLocalImageProviders is a runner on rt, its work under workRoot and an
// operation's files under storage.
func NewLocalImageProviders(rt *DockerRuntime, workRoot, storage string) *LocalImageProviders {
	a := NewActivitiesWithOptions(nil, Options{Runtime: rt, WorkRoot: workRoot, OrkerID: "orkctl-service-test-" + strconv.Itoa(os.Getpid())})
	a.services.setStorage(storage)
	a.services.setAnswerFS(true)
	// No probe runs here: what the image may reach is the tool's choice of
	// network, which its report states.
	a.services.setProbe(servicehost.ProbeResult{Ran: true, Fitness: servicehost.Fitness{Fit: true}}, time.Now())
	return &LocalImageProviders{a: a, r: newImageRunner(a, "orkctl")}
}

// OrkerID is the label its containers and volumes carry (ork.orker).
func (l *LocalImageProviders) OrkerID() string { return l.a.dispatcher.OrkerID }

// Bind gives p this runner, each operation bounded by callTimeout when p
// declares none.
func (l *LocalImageProviders) Bind(p *image.Provider, callTimeout time.Duration) error {
	return p.Bind(l.r, callTimeout)
}

// OnLogs hands each operation's captured output to f.
func (l *LocalImageProviders) OnLogs(f func(stdout, stderr string)) { l.r.logs = f }
