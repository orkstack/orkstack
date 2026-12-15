package dist_test

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"net/netip"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/config"
	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// compose.yaml, at the repository root, is the quickstart a user runs from a
// clone (docs/GETTING_STARTED.md). These tests hold it to the quickstart
// contract (docs/DEPLOY.md, "Running the published images";
// docs/SECURITY_MODEL.md): what it builds and pins, what it publishes, who
// sees the Docker socket, and how its services find each other. They read the
// committed file, so an edit that breaks the contract fails in the unit gate.
// scripts/quickstart-smoke.sh is the proof that it also runs: as the README
// says, from a fresh clone, and on a release's own images before the release
// publishes anything.

const (
	composePath    = "compose.yaml"
	devComposePath = "deploy/docker-compose.yml"
)

type composeFile struct {
	Name       string                    `yaml:"name"`
	Services   map[string]composeService `yaml:"services"`
	Volumes    map[string]any            `yaml:"volumes"`
	Networks   map[string]composeNetwork `yaml:"networks"`
	Extensions map[string]any            `yaml:",inline"`
	// source names the file in a failure; it is not part of the document.
	source string
}

// composeNetwork is a top-level network: the quickstart declares only its
// default network's subnet.
type composeNetwork struct {
	IPAM struct {
		Config []struct {
			Subnet string `yaml:"subnet"`
		} `yaml:"config"`
	} `yaml:"ipam"`
}

type composeService struct {
	Image           string              `yaml:"image"`
	Build           *composeBuild       `yaml:"build"`
	Scale           *int                `yaml:"scale"`
	Entrypoint      []string            `yaml:"entrypoint"`
	Command         []string            `yaml:"command"`
	Environment     map[string]string   `yaml:"environment"`
	Ports           []string            `yaml:"ports"`
	Volumes         []string            `yaml:"volumes"`
	Healthcheck     *composeHealthcheck `yaml:"healthcheck"`
	Profiles        []string            `yaml:"profiles"`
	Init            bool                `yaml:"init"`
	StopGracePeriod string              `yaml:"stop_grace_period"`
	WorkingDir      string              `yaml:"working_dir"`
	DependsOn       composeDependsOn    `yaml:"depends_on"`
	// Other holds every key not named above, so a setting this file never
	// meant to carry (privileged, network_mode) is seen whatever it is called.
	Other map[string]any `yaml:",inline"`
}

// composeBuild is build in either of its forms: a context directory, or a
// mapping.
type composeBuild struct {
	Context    string `yaml:"context"`
	Dockerfile string `yaml:"dockerfile"`
	Target     string `yaml:"target"`
	// Other holds every other key (args, additional_contexts, ...), so one
	// this file never meant to carry is seen.
	Other map[string]any `yaml:",inline"`
}

func (b *composeBuild) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		b.Context = node.Value
		return nil
	}
	type plain composeBuild
	return node.Decode((*plain)(b))
}

type composeHealthcheck struct {
	Test     []string `yaml:"test"`
	Interval string   `yaml:"interval"`
	Timeout  string   `yaml:"timeout"`
	Retries  int      `yaml:"retries"`
}

type composeDependency struct {
	Condition string `yaml:"condition"`
	Restart   bool   `yaml:"restart"`
}

// composeDependsOn is depends_on in either of its forms: a list of names
// (each waits for the service to start) or a map with a condition.
type composeDependsOn map[string]composeDependency

func (d *composeDependsOn) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.SequenceNode {
		var names []string
		if err := node.Decode(&names); err != nil {
			return err
		}
		*d = composeDependsOn{}
		for _, name := range names {
			(*d)[name] = composeDependency{Condition: "service_started"}
		}
		return nil
	}
	var m map[string]composeDependency
	if err := node.Decode(&m); err != nil {
		return err
	}
	*d = m
	return nil
}

func parseCompose(t *testing.T, name string, data []byte) composeFile {
	t.Helper()
	var doc composeFile
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	must.OKf(t, decoder.Decode(&doc), "%s", name)
	if len(doc.Services) == 0 {
		t.Fatalf("%s declares no services", name)
	}
	doc.source = name
	return doc
}

func loadCompose(t *testing.T) composeFile {
	t.Helper()
	return parseCompose(t, composePath, readRepoFile(t, composePath))
}

func (c composeFile) service(t *testing.T, name string) composeService {
	t.Helper()
	svc, ok := c.Services[name]
	if !ok {
		t.Fatalf("%s has no service %q", c.source, name)
	}
	return svc
}

func (c composeFile) serviceNames() []string {
	names := make([]string, 0, len(c.Services))
	for name := range c.Services {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

var (
	digestPinnedImage = regexp.MustCompile(`^[^\s@$]+@sha256:[0-9a-f]{64}$`)
	taggedAndDigested = regexp.MustCompile(`^[^\s@$]+:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}@sha256:[0-9a-f]{64}$`)
	exactVersionImage = regexp.MustCompile(`^[^\s@$:]+:[0-9]+\.[0-9]+\.[0-9]+$`)
)

// imageProblem says why an image the quickstart pulls is not pinned to
// something that cannot move, or returns "". An image is acceptable when it
// names its digest, or an exact version: the development stack pins Temporal
// by version and the quickstart runs the same one.
func imageProblem(image string) string {
	switch {
	case taggedAndDigested.MatchString(image), digestPinnedImage.MatchString(image):
		return ""
	case exactVersionImage.MatchString(image):
		return ""
	}
	return "is neither pinned by digest nor an exact x.y.z version"
}

// sourceTargets are the platform's services, each built from
// deploy/source/Dockerfile's target of its own name.
var sourceTargets = []string{"ork", "orker", "orkctl"}

// quickstartToolServices are the quickstart's one-shot steps built from the
// source Dockerfile's quickstart-tools target: development helpers no release
// publishes, so the release smoke builds them from its checkout.
var quickstartToolServices = []string{"identity", "release"}

// activityImage is the name the stack builds a first-party activity as, and
// pushes and pins it by: an image of its own registry, on the host port that
// moves with ORKSTACK_REGISTRY_PORT.
func activityImage(name string) string {
	return registryHost + "/orkstack/" + dist.ActivityPrefix + name + ":local"
}

// registryHost is the registry's address as the host's Docker daemon and the
// engine both reach it: loopback, on the one port that can be moved.
const registryHost = "127.0.0.1:${ORKSTACK_REGISTRY_PORT-5002}"

// TestQuickstartCompose_BuildsFromTheCheckoutAndPinsTheRest: a clone is all
// the quickstart needs, so the platform and the first-party activities are
// built from it, and every image it pulls is pinned.
func TestQuickstartCompose_BuildsFromTheCheckoutAndPinsTheRest(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	targets := map[string]bool{}
	for _, s := range sourceStages(t) {
		targets[s.name] = true
	}
	built := map[string]bool{}
	for _, name := range quickstartToolServices {
		built[name] = true
		if b := doc.service(t, name).Build; b == nil || b.Context != "." || b.Dockerfile != sourceDockerfilePath || b.Target != "quickstart-tools" || len(b.Other) != 0 {
			t.Errorf("service %s builds %+v, want context ., dockerfile %s, target quickstart-tools and nothing else", name, b, sourceDockerfilePath)
		}
	}
	for _, name := range sourceTargets {
		built[name] = true
		svc := doc.service(t, name)
		// The Orker alone is told a commit: a reach probe image must carry its
		// Orker's own, and one that says unknown matches none.
		var other map[string]any
		if name == "orker" {
			other = map[string]any{"args": map[string]any{"COMMIT": "${ORKSTACK_COMMIT-quickstart}"}}
		}
		if b := svc.Build; b == nil || b.Context != "." || b.Dockerfile != sourceDockerfilePath || b.Target != name ||
			(len(other) != 0 || len(b.Other) != 0) && !reflect.DeepEqual(b.Other, other) {
			t.Errorf("service %s builds %+v, want context ., dockerfile %s, target %s and only %v", name, b, sourceDockerfilePath, name, other)
		}
		if !targets[name] {
			t.Errorf("service %s builds the target %s, which %s does not have", name, name, sourceDockerfilePath)
		}
		if svc.Image != "" {
			t.Errorf("service %s names its image %q; compose names it after the project, and nothing is published", name, svc.Image)
		}
	}
	for _, name := range dist.ActivityNames() {
		service := dist.ActivityPrefix + name
		built[service] = true
		svc := doc.service(t, service)
		if b := svc.Build; b == nil || b.Context != "images/"+service || b.Dockerfile != "" || b.Target != "" || len(b.Other) != 0 {
			t.Errorf("service %s builds %+v, want the context images/%s and nothing else", service, b, service)
		}
		if svc.Image != activityImage(name) {
			t.Errorf("service %s is built as %q, want %q", service, svc.Image, activityImage(name))
		}
		readRepoFile(t, "images/"+service+"/Dockerfile")
	}
	// The first-party source images, from the module they share.
	for _, name := range dist.SourceNames() {
		service := dist.SourcePrefix + name
		built[service] = true
		svc := doc.service(t, service)
		if b := svc.Build; b == nil || b.Context != "images/sources" || b.Dockerfile != "../"+service+"/Dockerfile" || b.Target != "" || len(b.Other) != 0 {
			t.Errorf("service %s builds %+v, want the context images/sources, the Dockerfile ../%s/Dockerfile and nothing else", service, b, service)
		}
		if want := registryHost + "/orkstack/" + service + ":local"; svc.Image != want {
			t.Errorf("service %s is built as %q, want %q", service, svc.Image, want)
		}
		readRepoFile(t, "images/"+service+"/Dockerfile")
	}
	// Every activity under images/ is one the stack builds: one added there
	// and not here would be missing from the quickstart's catalog.
	entries, err := os.ReadDir(filepath.Join(repoRoot(t), "images"))
	must.OK(t, err)
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), dist.ActivityPrefix) && !built[e.Name()] {
			t.Errorf("images/%s is a first-party activity the quickstart does not build", e.Name())
		}
	}
	for _, name := range doc.serviceNames() {
		svc := doc.Services[name]
		switch {
		case built[name]:
		case svc.Build != nil:
			t.Errorf("service %s builds %+v; only the platform and the first-party activities and source images are built here", name, svc.Build)
		default:
			if problem := imageProblem(svc.Image); problem != "" {
				t.Errorf("service %s: image %q %s", name, svc.Image, problem)
			}
		}
	}
	// The check is not vacuous.
	for _, floating := range []string{
		"temporalio/temporal", "temporalio/temporal:latest", "temporalio/temporal:1.8", "temporalio/temporal:stable",
		"chrislusf/seaweedfs:latest", "${ORKSTACK_ORK_IMAGE}", "${ORKSTACK_ORK_IMAGE:-ghcr.io/orkstack/ork:latest}",
		"registry:3@sha256:" + strings.Repeat("a", 63),
	} {
		if imageProblem(floating) == "" {
			t.Errorf("the pin check accepts %q", floating)
		}
	}
}

// TestQuickstartCompose_TheEnginePinsTheActivitiesThePushPushes: an Orkflow
// pins each task's image by its registry digest at apply, so the activities
// are pushed to the stack's own registry before the engine starts, and the
// engine's catalog names exactly what was pushed, at an address both the
// host's daemon and the engine reach.
func TestQuickstartCompose_TheEnginePinsTheActivitiesThePushPushes(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	var catalog struct {
		Activities map[string]string `yaml:"activities"`
	}
	decoder := yaml.NewDecoder(strings.NewReader(doc.service(t, "ork").Environment["ORK_ACTIVITY_CATALOG"]))
	decoder.KnownFields(true)
	must.OKf(t, decoder.Decode(&catalog), "ORK_ACTIVITY_CATALOG")
	if got, want := sorted(slices.Collect(maps.Keys(catalog.Activities))), sorted(dist.ActivityNames()); !slices.Equal(got, want) {
		t.Errorf("the catalog names %v, want every first-party activity %v", got, want)
	}
	for name, ref := range catalog.Activities {
		if ref != activityImage(name) {
			t.Errorf("the catalog resolves %s to %q, but the stack builds and pushes it as %q", name, ref, activityImage(name))
		}
	}

	push := doc.service(t, "activities")
	if len(push.Command) != 1 {
		t.Fatalf("the activities step runs %d commands, want one script", len(push.Command))
	}
	loop := regexp.MustCompile(`for name in ([a-z ]+); do`).FindStringSubmatch(push.Command[0])
	if loop == nil || !slices.Equal(strings.Fields(loop[1]), dist.ActivityNames()) {
		t.Errorf("the activities step pushes %v, want %v", loop, dist.ActivityNames())
	}
	if want := `docker push --quiet "` + activityImage("$$name") + `"`; !strings.Contains(push.Command[0], want) {
		t.Errorf("the activities step does not push %s", want)
	}
	if !slices.Equal(push.Entrypoint, []string{"sh", "-ec"}) {
		t.Errorf("the activities step runs %v; want sh -ec, so a failed push fails it and the engine never starts", push.Entrypoint)
	}
	if dep := doc.service(t, "ork").DependsOn["activities"]; dep.Condition != "service_completed_successfully" {
		t.Errorf("the engine waits for the activities step with %q, want service_completed_successfully", dep.Condition)
	}

	// The registry is published on the host's loopback for the daemon, and a
	// forwarder in the engine's own network namespace serves the same port
	// on its loopback, so one reference reaches the registry from both.
	registry := doc.service(t, "registry")
	if !slices.Equal(registry.Ports, []string{registryHost + ":5000"}) {
		t.Errorf("the registry publishes %v, want %s:5000", registry.Ports, registryHost)
	}
	if hc := registry.Healthcheck; hc == nil || !strings.Contains(strings.Join(hc.Test, " "), "127.0.0.1:5000/v2/") {
		t.Errorf("the registry's health check does not ask its API on 5000: the push would start before it answers")
	}
	forward := doc.service(t, "registry-forward")
	if mode := forward.Other["network_mode"]; mode != "service:ork" {
		t.Errorf("the forwarder runs in network %v, want service:ork: the engine resolves the catalog on its own loopback", mode)
	}
	if want := []string{"TCP4-LISTEN:${ORKSTACK_REGISTRY_PORT-5002},bind=127.0.0.1,fork,reuseaddr", "TCP:registry:5000"}; !slices.Equal(forward.Command, want) {
		t.Errorf("the forwarder runs %v, want %v", forward.Command, want)
	}
}

func TestQuickstartCompose_InfraPinsMatchTheDevStack(t *testing.T) {
	t.Parallel()
	quickstart := loadCompose(t)
	dev := parseCompose(t, devComposePath, readRepoFile(t, devComposePath))
	for _, name := range []string{"temporal", "seaweedfs", "registry", "nats", "moto", "vault",
		"otel-collector", "loki", "tempo", "prometheus", "grafana"} {
		got, want := quickstart.service(t, name).Image, dev.service(t, name).Image
		if got != want {
			t.Errorf("service %s runs %q, but deploy/docker-compose.yml, whose pin the proof tests, runs %q", name, got, want)
		}
	}
	// The seed step runs the nats-box `make up` seeds with, by one pin.
	if got, want := quickstart.service(t, "seed").Image, pinFile(t, "deploy/nats-box-image.txt"); got != want {
		t.Errorf("the seed step runs %q, but deploy/nats-box-image.txt pins %q", got, want)
	}
	// The push runs the docker CLI the Orker's image carries, by one pin.
	for _, stages := range [][]dfStage{dockerfileStages(t), sourceStages(t)} {
		if got, want := quickstart.service(t, "activities").Image, stageNamed(t, stages, "docker-cli").image; got != want {
			t.Errorf("the activities step runs %q, but the orker's docker CLI is %q", got, want)
		}
	}
	// The object store is the same server with the same bucket, and the
	// bucket is the one the engine and the Orker are told to use.
	flag := regexp.MustCompile(`^-bucket=(.+)$`)
	for _, arg := range quickstart.service(t, "seaweedfs").Command {
		if m := flag.FindStringSubmatch(arg); m != nil {
			if bucket := quickstart.service(t, "ork").Environment["ORK_S3_BUCKET"]; m[1] != bucket {
				t.Errorf("seaweedfs creates the bucket %q, but the engine uses %q", m[1], bucket)
			}
			return
		}
	}
	t.Error("the seaweedfs command creates no bucket (-bucket=...)")
}

func TestQuickstartCompose_PublishesOnlyOnLoopback(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	hostPort := regexp.MustCompile(`^([0-9]+|\$\{ORKSTACK_[A-Z0-9_]+-[0-9]+\})$`)
	published := map[string][]string{}
	for _, name := range doc.serviceNames() {
		for _, port := range doc.Services[name].Ports {
			parts := splitColon(port)
			// The brokers alone may be published where an event source's
			// instance reaches them: loopback unless ORK_DEV_BRIDGE_ADDR
			// names the Docker bridge's address.
			address := "127.0.0.1"
			if name == "nats" || (name == "moto" && !strings.Contains(port, "MOTO_LOOPBACK")) {
				address = "${ORK_DEV_BRIDGE_ADDR-127.0.0.1}"
			}
			if len(parts) != 3 || parts[0] != address || !hostPort.MatchString(parts[1]) {
				t.Errorf("service %s publishes %q; a published port is 127.0.0.1:<port or ${ORKSTACK_*-default}>:<container port>", name, port)
				continue
			}
			published[name] = append(published[name], parts[2])
		}
		if _, ok := doc.Services[name].Other["expose"]; ok {
			t.Errorf("service %s declares expose; nothing but the published ports is reachable", name)
		}
	}
	// Moto twice, one of each kind: on the bridge for an event source's
	// instance, and on loopback at its own port for the providers.
	var motoPorts []string
	for _, port := range doc.Services["moto"].Ports {
		motoPorts = append(motoPorts, splitColon(port)[0]+":"+splitColon(port)[1])
	}
	if want := []string{"${ORK_DEV_BRIDGE_ADDR-127.0.0.1}:${ORKSTACK_MOTO_PORT-4566}", "127.0.0.1:${ORKSTACK_MOTO_LOOPBACK_PORT-4567}"}; !slices.Equal(sorted(motoPorts), sorted(want)) {
		t.Errorf("moto publishes on %v, want %v", motoPorts, want)
	}
	// Exactly the Temporal UI, the API (which serves the web UI), the
	// registry the host's daemon pulls the activities from, and Dex, where
	// the browser signs in; the Temporal frontend and the object store, which
	// the Orker reaches from the host's network; and the brokers, NATS and
	// Moto, which an event source's instance reads; the Collector's OTLP
	// receiver, which the Orker pushes to from the host's network, and
	// Grafana; and Moto again, and Vault, on loopback, where the Orker's
	// providers reach them. The admin listeners stay inside the network.
	want := map[string][]string{"temporal": {"8233", "7233"}, "ork": {"8080"}, "registry": {"5000"}, "dex": {"5554"},
		"seaweedfs": {"8333"}, "nats": {"4222"}, "moto": {"5000", "5000"}, "vault": {"8200"}, "otel-collector": {"4318"}, "grafana": {"3000"}}
	if len(published) != len(want) {
		t.Errorf("published ports %v, want %v", published, want)
	}
	for name, ports := range want {
		if !slices.Equal(published[name], ports) {
			t.Errorf("service %s publishes %v, want %v", name, published[name], ports)
		}
	}
}

// hostPathSource reports whether a volume's source is a path on the host, not
// a named volume.
func hostPathSource(source string) bool {
	return strings.HasPrefix(source, "/") || strings.HasPrefix(source, ".") ||
		strings.HasPrefix(source, "~") || strings.HasPrefix(source, "$")
}

// observabilityKit is the observability profile's services, which the
// quickstart runs as `make up-observability` does.
var observabilityKit = map[string]bool{"otel-collector": true, "loki": true, "tempo": true, "prometheus": true, "grafana": true}

func TestQuickstartCompose_OnlyTheOrkerAndThePushSeeTheDockerSocket(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	touchesSocket := func(volume string) bool {
		parts := splitColon(volume)
		return strings.Contains(parts[0], "docker.sock") || strings.Contains(parts[0], "DOCKER_SOCKET") ||
			(len(parts) > 1 && strings.HasSuffix(parts[1], "docker.sock"))
	}
	const socket = "${ORKSTACK_DOCKER_SOCKET-/var/run/docker.sock}:/var/run/docker.sock"
	for _, name := range doc.serviceNames() {
		svc := doc.Services[name]
		sockets := 0
		for _, volume := range svc.Volumes {
			if touchesSocket(volume) {
				sockets++
			}
		}
		if _, set := svc.Environment["DOCKER_HOST"]; set {
			t.Errorf("service %s sets DOCKER_HOST; only the Orker and the push talk to a daemon, through the socket they mount", name)
		}
		switch {
		case (name == "orker" || name == "activities") && sockets != 1:
			t.Errorf("service %s mounts the Docker socket %d times, want once", name, sockets)
		case name != "orker" && name != "activities" && sockets != 0:
			t.Errorf("service %s mounts the Docker socket; whoever has it controls the host, so only the orker and the push may", name)
		}
	}
	if volumes := doc.service(t, "orker").Volumes; len(volumes) == 0 || volumes[0] != socket {
		t.Errorf("the orker's first volume is %v; want %s", volumes, socket)
	}
	// The push step also writes the Orker's configuration, naming the probe
	// image it pushed, into a volume the Orker reads.
	if volumes := doc.service(t, "activities").Volumes; !slices.Equal(volumes, []string{socket, "orker-config:/orker-config"}) {
		t.Errorf("the activities step mounts %v; want the socket and the Orker's configuration volume alone", volumes)
	}
	// No other service sees a host path at all, but the CLI's read-only
	// checkout, Dex's configuration and the observability kit's
	// (deploy/observability/), read-only; the Orker sees the socket, its work directory and the host's
	// /dev/shm, where tasks' secrets lie (orker.secrets.dir), and nothing
	// else.
	for _, name := range doc.serviceNames() {
		for _, volume := range doc.Services[name].Volumes {
			parts := splitColon(volume)
			if !hostPathSource(parts[0]) {
				continue
			}
			switch {
			case name == "orker":
			case name == "activities" && volume == socket:
			case name == "orkctl" && volume == "./:/work:ro":
			case name == "dex" && volume == "./deploy/dex/config.yaml:/etc/dex/config.yaml:ro":
			case name == "seed" && volume == "./scripts/dev-seed.sh:/seed/dev-seed.sh:ro":
			case observabilityKit[name] && strings.HasPrefix(path.Clean(parts[0]), "deploy/observability/") &&
				strings.HasSuffix(volume, ":ro"):
			default:
				t.Errorf("service %s mounts the host path %q", name, volume)
			}
		}
	}
	if v := doc.service(t, "orker").Volumes; len(v) != 6 || !slices.Contains(v, "orker-token:/orker:ro") ||
		!slices.Contains(v, "orker-config:/orker-config:ro") || !slices.Contains(v, "vault-tls:/vault-tls:ro") {
		t.Errorf("the orker has %d volumes (%v), want its socket, its work directory, /dev/shm, and its token's, its configuration's and Vault's CA's volumes, read-only",
			len(v), v)
	}
}

// TestQuickstartCompose_EachCredentialVolumeOnlyItsReaders: the identity
// step writes one volume per reader, so the Orker never reaches the engine's
// signing keys or the admin's token, and orkctl never reaches a key.
func TestQuickstartCompose_EachCredentialVolumeOnlyItsReaders(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	want := map[string][]string{
		"identity":    {"identity identity:/identity", "ork identity:/identity:ro"},
		"admin-token": {"identity admin-token:/admin", "orkctl admin-token:/admin:ro", "release admin-token:/admin:ro"},
		// The Orker's token and its store key's secret; the step that grants
		// that key on the store reads the secret.
		"orker-token": {"identity orker-token:/orker", "orker orker-token:/orker:ro", "orker-store-key orker-token:/orker:ro"},
		"dex-tls":     {"dex dex-tls:/etc/dex/tls:ro", "identity dex-tls:/dex", "ork dex-tls:/dex:ro"},
	}
	got := map[string][]string{}
	for _, name := range doc.serviceNames() {
		for _, volume := range doc.Services[name].Volumes {
			source, _, _ := strings.Cut(volume, ":")
			if _, ok := want[source]; ok {
				got[source] = append(got[source], name+" "+volume)
			}
		}
	}
	for volume, mounts := range want {
		if g := sorted(got[volume]); !slices.Equal(g, mounts) {
			t.Errorf("volume %s is mounted as %v, want %v", volume, g, mounts)
		}
	}
	if file := doc.service(t, "orker").Environment["ORK_ORKER_ENGINE_AUTH_TOKEN_FILE"]; file != "/orker/orker.token" {
		t.Errorf("the Orker reads its token from %q, want /orker/orker.token", file)
	}
}

// TestQuickstartCompose_TheOrkersShmIsTheHosts: a task's secrets lie only on
// memory, under /dev/shm, and the daemon binds them by that path, so the
// Orker's /dev/shm is the host's, at the same path.
func TestQuickstartCompose_TheOrkersShmIsTheHosts(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	if !slices.Contains(doc.service(t, "orker").Volumes, "/dev/shm:/dev/shm") {
		t.Errorf("the orker mounts %v; want the host's /dev/shm at /dev/shm, where its daemon binds tasks' secrets from", doc.service(t, "orker").Volumes)
	}
}

func TestQuickstartCompose_TheOrkerWorkdirIsTheSamePathInsideAndOut(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	orker := doc.service(t, "orker")
	var mounts []string
	for _, volume := range orker.Volumes {
		if strings.Contains(volume, "ORKSTACK_WORKDIR") {
			mounts = append(mounts, volume)
		}
	}
	if len(mounts) != 1 {
		t.Fatalf("the orker mounts its work directory %d times (%v), want once", len(mounts), orker.Volumes)
	}
	parts := splitColon(mounts[0])
	if len(parts) != 2 || parts[0] != parts[1] {
		t.Errorf("the orker mounts %q; the work directory must be the same path inside and out, because the Docker "+
			"daemon bind-mounts each task's workspace from the host path the Orker names", mounts[0])
	}
	if got := orker.Environment["ORK_ORKER_WORKDIR"]; got != parts[0] {
		t.Errorf("ORK_ORKER_WORKDIR is %q, but the mount is %q: the Orker would name a path the daemon cannot find", got, parts[0])
	}
	_, optional := composeVariables(mounts[0])
	def, ok := optional["ORKSTACK_WORKDIR"]
	// Under the user's home, never a shared directory such as /tmp: another
	// user who created it first would own it, and could swap a task's
	// directories for links the daemon then mounts.
	if !ok || !strings.HasPrefix(def, "${HOME}/") || !path.IsAbs(strings.TrimPrefix(def, "${HOME}")) ||
		strings.ContainsAny(def, " \t") {
		t.Errorf("ORKSTACK_WORKDIR defaults to %q; want a path under ${HOME} with no space", def)
	}
	// The Orker's identity names its lock and its containers' label; a fixed
	// default keeps both stable when the container is recreated.
	if id := orker.Environment["ORK_ORKER_ID"]; !strings.HasPrefix(id, "${ORKSTACK_ORKER_ID-") {
		t.Errorf("ORK_ORKER_ID is %q; want ${ORKSTACK_ORKER_ID-<default>}", id)
	}
}

// TestQuickstartCompose_TheOrkerHasItsOwnScopedKey: the quickstart's Orker
// signs with a key of its own, which orker-store-key grants the documented
// Orker policy on the stack's bucket and nothing else, as `make up` grants
// its Orker one (scripts/stack.sh grant_orker_store_key), so the engine admits
// runs that hold a task identity (docs/GETTING_STARTED.md). The admin key is
// the engine's alone.
func TestQuickstartCompose_TheOrkerHasItsOwnScopedKey(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	ork, orker, grant := doc.service(t, "ork"), doc.service(t, "orker"), doc.service(t, "orker-store-key")
	bucket := ork.Environment["ORK_S3_BUCKET"]
	if want := strings.Join(s3scope.OrkerPolicy().SeaweedActions(bucket), ","); grant.Environment["ORKER_STORE_ACTIONS"] != want {
		t.Errorf("orker-store-key grants %q, want the Orker policy on %s: %q", grant.Environment["ORKER_STORE_ACTIONS"], bucket, want)
	}
	user := orker.Environment["ORK_S3_ACCESS_KEY"]
	if user == "" || user == ork.Environment["ORK_S3_ACCESS_KEY"] || grant.Environment["ORKER_STORE_USER"] != user {
		t.Errorf("the Orker signs as %q, orker-store-key grants %q, the engine signs as %q: want the Orker's own key, granted",
			user, grant.Environment["ORKER_STORE_USER"], ork.Environment["ORK_S3_ACCESS_KEY"])
	}
	// Its secret is never in the file: the Orker reads it from the identity
	// step's file, through the configuration the push step writes.
	if secret, ok := orker.Environment["ORK_S3_SECRET_KEY"]; ok {
		t.Errorf("the Orker's environment sets ORK_S3_SECRET_KEY (%q): its secret is the identity step's file", secret)
	}
	const secretFile = `storage:\n  s3:\n    secret_key:\n      file: /orker/store.secret\n`
	for _, cfg := range []struct {
		doc     composeFile
		service string
	}{
		{doc, "activities"},
		{parseCompose(t, "deploy/release-smoke.yaml", readRepoFile(t, "deploy/release-smoke.yaml")), "activities"},
	} {
		if script := strings.Join(cfg.doc.service(t, cfg.service).Command, "\n"); !strings.Contains(script, secretFile) || !strings.Contains(script, ">/orker-config/orker.yaml") {
			t.Errorf("%s: %s does not write the Orker's configuration reading its store secret from /orker/store.secret:\n%s", cfg.doc.source, cfg.service, script)
		}
	}
	// SeaweedFS's own s3.configure, from the store's image, in its network
	// namespace; the secret goes to it on stdin, never on a command line.
	if store := doc.service(t, "seaweedfs"); grant.Image != store.Image {
		t.Errorf("orker-store-key runs %q, want the store's own image %q", grant.Image, store.Image)
	}
	if mode := grant.Other["network_mode"]; mode != "service:seaweedfs" {
		t.Errorf("orker-store-key's network_mode is %v, want service:seaweedfs", mode)
	}
	script := strings.Join(grant.Command, "\n")
	for _, want := range []string{
		`secret="$$(cat /orker/store.secret)"`,
		`| weed shell >/dev/null 2>&1`,
		`-secret_key=%s`,
		// Asked of the store: a key the policy grants, and one it does not.
		`"$$granted" = 404`, `"$$refused" = 403`, `metadata/schedules/`, `"$$identity" = 403`, `metadata/identity/`,
		// Granted afresh: what an earlier, wider grant left is removed first.
		`s3.configure -user=%s -delete -apply`,
		// A first `up` has no key to remove: that answer alone passes.
		`*"user $$ORKER_STORE_USER not found"*) ;;`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("orker-store-key's script lacks %q:\n%s", want, script)
		}
	}
	if strings.Contains(script, "weed shell -") || strings.Contains(script, "curl -u") || strings.Contains(script, "--user") {
		t.Errorf("orker-store-key passes its secret on a command line:\n%s", script)
	}
}

func TestQuickstartCompose_EngineAndOrkerShareOneStore(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	ork, orker := doc.service(t, "ork"), doc.service(t, "orker")
	// Every setting that decides which Temporal and which store a process
	// talks to is the same on both, absent included. The Orker runs on the
	// host's network, so it names the same services where they are
	// published on 127.0.0.1.
	sameService := map[string]string{
		"ORK_S3_ENDPOINT":      "http://127.0.0.1:${ORKSTACK_S3_PORT-8333}",
		"ORK_TEMPORAL_ADDRESS": "127.0.0.1:${ORKSTACK_TEMPORAL_PORT-7233}",
	}
	// The one difference is the key: the Orker signs with its own, scoped
	// (TestQuickstartCompose_TheOrkerHasItsOwnScopedKey).
	ownKey := map[string]bool{"ORK_S3_ACCESS_KEY": true, "ORK_S3_SECRET_KEY": true}
	for key := range ork.Environment {
		if ownKey[key] {
			continue
		}
		if strings.HasPrefix(key, "ORK_S3_") || strings.HasPrefix(key, "ORK_TEMPORAL_") {
			if _, ok := orker.Environment[key]; !ok {
				t.Errorf("the engine sets %s but the orker does not", key)
			}
		}
	}
	for _, key := range sortedKeys(orker.Environment) {
		if ownKey[key] {
			continue
		}
		if strings.HasPrefix(key, "ORK_S3_") || strings.HasPrefix(key, "ORK_TEMPORAL_") {
			want := ork.Environment[key]
			if published, ok := sameService[key]; ok {
				want = published
			}
			if orker.Environment[key] != want {
				t.Errorf("%s is %q for the orker, want %q", key, orker.Environment[key], want)
			}
		}
	}
	for _, key := range []string{"ORK_DEPLOYMENT_NAME", "ORK_BUILD_ID", "ORK_ORKER_POOL"} {
		if ork.Environment[key] != orker.Environment[key] {
			t.Errorf("%s differs between the engine and the orker: %q, %q", key, ork.Environment[key], orker.Environment[key])
		}
	}
	// And it is a shared one: object storage the other containers can reach,
	// on the port and with the bucket the store really serves, not a local
	// directory each container would have to itself.
	if backend := ork.Environment["ORK_ARTIFACT_BACKEND"]; backend != "s3" {
		t.Errorf("ORK_ARTIFACT_BACKEND is %q, want s3: a filesystem store would not be shared", backend)
	}
	if got := ork.Environment["ORK_S3_ENDPOINT"]; got != "http://seaweedfs:8333" {
		t.Errorf("ORK_S3_ENDPOINT is %q, want the seaweedfs service on the S3 port its health check probes (8333)", got)
	}
	if got := ork.Environment["ORK_TEMPORAL_ADDRESS"]; got != "temporal:7233" {
		t.Errorf("ORK_TEMPORAL_ADDRESS is %q, want the temporal service on its frontend port (7233)", got)
	}
	if hc := doc.service(t, "seaweedfs").Healthcheck; hc == nil || !strings.Contains(strings.Join(hc.Test, " "), "localhost:8333") {
		t.Errorf("the seaweedfs health check does not probe the S3 port 8333 the engine is told to use")
	}
	if ports := doc.Services["seaweedfs"].Ports; !slices.Equal(ports, []string{"127.0.0.1:${ORKSTACK_S3_PORT-8333}:8333"}) {
		t.Errorf("the object store publishes %v, want its S3 port on loopback alone, where the Orker reaches it", ports)
	}
	if !slices.Contains(ork.Ports, "127.0.0.1:${ORKSTACK_API_PORT-8080}:8080") ||
		orker.Environment["ORK_ORKER_ENGINE_URL"] != "http://127.0.0.1:${ORKSTACK_API_PORT-8080}" {
		t.Errorf("the orker asks its engine at %q; want the API where ork publishes it, http://127.0.0.1:${ORKSTACK_API_PORT-8080}",
			orker.Environment["ORK_ORKER_ENGINE_URL"])
	}
	if ports := doc.Services["temporal"].Ports; !slices.Contains(ports, "127.0.0.1:${ORKSTACK_TEMPORAL_PORT-7233}:7233") {
		t.Errorf("temporal publishes %v; the Orker reaches its frontend on 127.0.0.1:${ORKSTACK_TEMPORAL_PORT-7233}", ports)
	}
}

// TestStoreHealthcheck_PassesOnlyOnceTheBucketServes: on an empty volume `weed
// mini` serves S3 for seconds before it creates its -bucket, and in that gap the
// Orker's boot probe is refused 403 and the engine's first read finds no bucket;
// each exits. A health check that only asks whether a port answers let the
// quickstart's first starts run into that. So in both stacks it asks for the
// bucket the services use, failing on the 404 (-f), signed as they sign; `make
// up`, which has no depends_on, waits for the same bucket itself.
func TestStoreHealthcheck_PassesOnlyOnceTheBucketServes(t *testing.T) {
	t.Parallel()
	quickstart := loadCompose(t)
	dev := parseCompose(t, devComposePath, readRepoFile(t, devComposePath))
	engine := quickstart.service(t, "ork").Environment
	tests := []struct {
		doc                    composeFile
		bucket, access, secret string
	}{
		{quickstart, engine["ORK_S3_BUCKET"], engine["ORK_S3_ACCESS_KEY"], engine["ORK_S3_SECRET_KEY"]},
		// `make up` starts the services itself: the code's default bucket, and the
		// key it sets (TestDevStack_SetsTheStoresKey).
		{dev, artifacts.DefaultS3Bucket, s3bucket.DevAccessKey, s3bucket.DevSecretKey},
	}
	for _, tt := range tests {
		store := tt.doc.service(t, "seaweedfs")
		if !slices.Contains(store.Command, "-bucket="+tt.bucket) {
			t.Errorf("%s: the store runs %v, which does not create the bucket %q the services use", tt.doc.source, store.Command, tt.bucket)
		}
		// The store refuses what production refuses. With no keys it checks none,
		// so a wrong key would pass only here; and with keys, auto-create would
		// let an admin's first upload make a bucket that production never has.
		if got := [2]string{store.Environment["AWS_ACCESS_KEY_ID"], store.Environment["AWS_SECRET_ACCESS_KEY"]}; got != [2]string{tt.access, tt.secret} {
			t.Errorf("%s: the store's keys are %q, want the services' %q", tt.doc.source, got, [2]string{tt.access, tt.secret})
		}
		if !slices.Contains(store.Command, "-s3.autoCreateBucket=false") {
			t.Errorf("%s: the store runs %v, which makes a missing bucket on an admin's first upload", tt.doc.source, store.Command)
		}
		want := []string{
			"CMD", "curl", "-fsS", "-o", "/dev/null", "--head",
			"--aws-sigv4", "aws:amz:" + artifacts.DefaultS3Region + ":s3",
			"--user", tt.access + ":" + tt.secret,
			"http://localhost:8333/" + tt.bucket,
		}
		if store.Healthcheck == nil || !slices.Equal(store.Healthcheck.Test, want) {
			t.Errorf("%s: the store's health check is %+v, want %v: anything less passes before the bucket exists", tt.doc.source, store.Healthcheck, want)
		}
	}
	wait := "curl -fs -o /dev/null --head --aws-sigv4 aws:amz:" + artifacts.DefaultS3Region + ":s3 --user " +
		s3bucket.DevAccessKey + ":" + s3bucket.DevSecretKey + " http://localhost:9000/" + artifacts.DefaultS3Bucket
	if !strings.Contains(string(readRepoFile(t, "scripts/stack.sh")), wait) {
		t.Errorf("scripts/stack.sh does not wait for the store with %q: it starts the engine and the Orker itself, so nothing else makes them wait for the bucket", wait)
	}
	// `make run-ork` and `make run-orker` follow these by hand, with no
	// depends_on either, so the targets return only once that check has passed.
	makefile := string(readRepoFile(t, "Makefile"))
	for _, recipe := range []string{"\t$(COMPOSE) up -d --wait\n", "\t$(COMPOSE) -f deploy/observability/compose.backends.yaml --profile observability up -d --wait\n"} {
		if !strings.Contains(makefile, recipe) {
			t.Errorf("the Makefile has no recipe %q: `make infra-up` would return before the store's bucket exists", recipe)
		}
	}
}

// TestKindStore_IsReadyOnlyOnceTheBucketServes: the kind base runs the same
// store, so the same gap. Its readiness probe is the compose files' health
// check, with the keys and the bucket that base's settings give its services,
// because scripts/kind-orker.sh takes a finished rollout to mean the store can
// be used, and without the probe a rollout finishes when the container starts.
func TestKindStore_IsReadyOnlyOnceTheBucketServes(t *testing.T) {
	t.Parallel()
	const infra = "deploy/kubernetes/kind/infra/infra.yaml"
	const settings = "deploy/kubernetes/kind/infra/kustomization.yaml"
	var kustomization struct {
		ConfigMapGenerator []struct {
			Literals []string `yaml:"literals"`
		} `yaml:"configMapGenerator"`
		SecretGenerator []struct {
			Literals []string `yaml:"literals"`
		} `yaml:"secretGenerator"`
	}
	if err := yaml.Unmarshal(readRepoFile(t, settings), &kustomization); err != nil {
		t.Fatalf("%s: %v", settings, err)
	}
	env := map[string]string{}
	for _, g := range kustomization.ConfigMapGenerator {
		for _, literal := range g.Literals {
			if k, v, ok := strings.Cut(literal, "="); ok {
				env[k] = v
			}
		}
	}
	for _, g := range kustomization.SecretGenerator {
		for _, literal := range g.Literals {
			if k, v, ok := strings.Cut(literal, "="); ok {
				env[k] = v
			}
		}
	}
	if env["ORK_S3_BUCKET"] == "" || env["ORK_S3_ACCESS_KEY"] == "" || env["ORK_S3_SECRET_KEY"] == "" {
		t.Fatalf("%s does not set the bucket and the keys: %v", settings, sortedKeys(env))
	}

	type container struct {
		Name string   `yaml:"name"`
		Args []string `yaml:"args"`
		Env  []struct {
			Name  string `yaml:"name"`
			Value string `yaml:"value"`
		} `yaml:"env"`
		ReadinessProbe *struct {
			Exec struct {
				Command []string `yaml:"command"`
			} `yaml:"exec"`
		} `yaml:"readinessProbe"`
	}
	var store *container
	decoder := yaml.NewDecoder(bytes.NewReader(readRepoFile(t, infra)))
	for {
		var doc struct {
			Kind string `yaml:"kind"`
			Spec struct {
				Template struct {
					Spec struct {
						Containers []container `yaml:"containers"`
					} `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		must.OKf(t, err, "%s", infra)
		if doc.Kind != "Deployment" {
			continue
		}
		for i, c := range doc.Spec.Template.Spec.Containers {
			if c.Name == "seaweedfs" {
				store = &doc.Spec.Template.Spec.Containers[i]
			}
		}
	}
	if store == nil {
		t.Fatalf("%s runs no seaweedfs container", infra)
	}
	if !slices.Contains(store.Args, "-bucket="+env["ORK_S3_BUCKET"]) {
		t.Errorf("%s: the store runs %v, which does not create the bucket %q the services use", infra, store.Args, env["ORK_S3_BUCKET"])
	}
	if !slices.Contains(store.Args, "-s3.autoCreateBucket=false") {
		t.Errorf("%s: the store runs %v, which makes a missing bucket on an admin's first upload", infra, store.Args)
	}
	storeEnv := map[string]string{}
	for _, e := range store.Env {
		storeEnv[e.Name] = e.Value
	}
	if storeEnv["AWS_ACCESS_KEY_ID"] != env["ORK_S3_ACCESS_KEY"] || storeEnv["AWS_SECRET_ACCESS_KEY"] != env["ORK_S3_SECRET_KEY"] {
		t.Errorf("%s: the store's keys are not the ones %s gives the services", infra, settings)
	}
	want := []string{
		"curl", "-fsS", "-o", "/dev/null", "--head",
		"--aws-sigv4", "aws:amz:" + artifacts.DefaultS3Region + ":s3",
		"--user", env["ORK_S3_ACCESS_KEY"] + ":" + env["ORK_S3_SECRET_KEY"],
		"http://localhost:8333/" + env["ORK_S3_BUCKET"],
	}
	if store.ReadinessProbe == nil || !slices.Equal(store.ReadinessProbe.Exec.Command, want) {
		t.Errorf("%s: the store's readiness probe is %+v, want %v: anything less passes before the bucket exists", infra, store.ReadinessProbe, want)
	}
	// The probe only helps a script that waits for it.
	if script := string(readRepoFile(t, "scripts/kind-orker.sh")); !strings.Contains(script, "rollout status deploy/temporal deploy/seaweedfs") {
		t.Error("scripts/kind-orker.sh no longer waits for the store's rollout, so the probe holds nothing back")
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// isSet reports whether a decoded YAML value turns anything on: not false,
// not empty, not an empty list.
func isSet(value any) bool {
	switch v := value.(type) {
	case nil:
		return false
	case bool:
		return v
	case string:
		return v != ""
	case []any:
		return len(v) != 0
	}
	return true
}

// forbiddenSettings lists what a published service may never carry (AGENTS.md
// §6): privilege, the host's namespaces, capabilities, devices, or a profile
// that turns a default protection off.
func forbiddenSettings(svc composeService) []string {
	var found []string
	for _, key := range []string{"privileged", "cap_add", "devices", "userns_mode", "cgroup", "cgroup_parent"} {
		if value, ok := svc.Other[key]; ok && isSet(value) {
			if text, isText := value.(string); isText && key == "cgroup" {
				key += ": " + text
			}
			found = append(found, key)
		}
	}
	for _, key := range []string{"network_mode", "pid", "ipc", "uts"} {
		if value, ok := svc.Other[key]; ok && value == "host" {
			found = append(found, key+": host")
		}
	}
	if options, ok := svc.Other["security_opt"].([]any); ok {
		for _, option := range options {
			if text, _ := option.(string); strings.Contains(text, "unconfined") {
				found = append(found, "security_opt: "+text)
			}
		}
	}
	for _, volume := range svc.Volumes {
		switch source := splitColon(volume)[0]; source {
		case "/", "/proc", "/sys", "/dev", "/etc", "/var/run", "/run", "/var/lib/docker":
			found = append(found, "volume "+volume)
		}
	}
	return found
}

func TestQuickstartCompose_NoPrivilegedHostNetworkOrHostPID(t *testing.T) {
	t.Parallel()
	// The registry's forwarder shares the engine's network (service:ork),
	// which is not the host's. The Orker alone runs on the host's network,
	// process and cgroup namespaces, as an Orker installed on the host does:
	// a source host opens a service's files through its process and probes
	// from a service's network, and an attempt's usage is read from its
	// container's cgroup. The containers it starts get none of them.
	doc := loadCompose(t)
	hostOrker := map[string]bool{"network_mode: host": true, "pid: host": true, "cgroup: host": true}
	for _, name := range doc.serviceNames() {
		var found []string
		for _, setting := range forbiddenSettings(doc.Services[name]) {
			if name == "orker" && hostOrker[setting] {
				delete(hostOrker, setting)
				continue
			}
			found = append(found, setting)
		}
		if len(found) != 0 {
			t.Errorf("service %s carries %v, which AGENTS.md section 6 forbids", name, found)
		}
	}
	if len(hostOrker) != 0 {
		t.Errorf("the orker does not run with %v; a containerized Orker cannot host event sources", sorted(slices.Collect(maps.Keys(hostOrker))))
	}
	// The check is not vacuous.
	bad := parseCompose(t, "bad", []byte(`
services:
  a: {image: x, privileged: true}
  b: {image: x, network_mode: host}
  c: {image: x, pid: host}
  d: {image: x, ipc: host}
  e: {image: x, cap_add: [SYS_ADMIN]}
  f: {image: x, devices: ["/dev/kvm"]}
  g: {image: x, security_opt: ["seccomp=unconfined"]}
  h: {image: x, volumes: ["/:/host"]}
  i: {image: x, userns_mode: host}
  j: {image: x, cgroup: host}
  ok: {image: x, network_mode: "service:other", privileged: false}
`))
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
		if len(forbiddenSettings(bad.Services[name])) == 0 {
			t.Errorf("forbiddenSettings missed service %s: %+v", name, bad.Services[name])
		}
	}
	if found := forbiddenSettings(bad.Services["ok"]); len(found) != 0 {
		t.Errorf("forbiddenSettings flagged a service sharing a service's network: %v", found)
	}
}

func TestQuickstartCompose_EveryLongRunningServiceHasAHealthcheck(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	var withoutOne, notStarted []string
	for _, name := range doc.serviceNames() {
		svc := doc.Services[name]
		if svc.Scale != nil {
			if *svc.Scale != 0 {
				t.Errorf("service %s has scale %d; a service runs once, or is built and never started (0)", name, *svc.Scale)
			}
			notStarted = append(notStarted, name)
		}
		if len(svc.Profiles) != 0 {
			t.Errorf("service %s is behind profiles %v, so `up` would neither build nor start it", name, svc.Profiles)
		}
		if svc.Healthcheck == nil {
			withoutOne = append(withoutOne, name)
			continue
		}
		hc := svc.Healthcheck
		if len(hc.Test) < 2 || (hc.Test[0] != "CMD" && hc.Test[0] != "CMD-SHELL") {
			t.Errorf("service %s: health check test %v is neither CMD nor CMD-SHELL", name, hc.Test)
		}
		for what, value := range map[string]string{"interval": hc.Interval, "timeout": hc.Timeout} {
			if d, err := time.ParseDuration(value); err != nil || d <= 0 {
				t.Errorf("service %s: health check %s %q is not a positive duration", name, what, value)
			}
		}
		if hc.Retries <= 0 {
			t.Errorf("service %s: health check retries %d; `up --wait` would never see it fail", name, hc.Retries)
		}
	}
	// What `up` builds and never starts (scale 0): the CLI, a command to run
	// and not a service to wait for, and the activities and source images,
	// which are pushed.
	wantNotStarted := []string{"orkctl"}
	for _, name := range dist.ActivityNames() {
		wantNotStarted = append(wantNotStarted, dist.ActivityPrefix+name)
	}
	for _, name := range dist.SourceNames() {
		wantNotStarted = append(wantNotStarted, dist.SourcePrefix+name)
	}
	if !slices.Equal(notStarted, sorted(wantNotStarted)) {
		t.Errorf("services built and never started: %v, want %v", notStarted, sorted(wantNotStarted))
	}
	// Without a health check: those; the one-shot steps, which exit once
	// done (the push and the identity step, which the engine waits for);
	// the forwarders, bare socats that `up --wait` sees running; and the
	// Collector and Loki, whose images carry no shell and no probe of their
	// own, and on which nothing waits (telemetry never blocks).
	wantWithout := append([]string{"activities", "identity", "seed", "orker-store-key", "registry-forward", "dex-forward", "moto-forward", "vault-forward", "engine-forward",
		"otel-collector", "loki"},
		wantNotStarted...)
	if !slices.Equal(withoutOne, sorted(wantWithout)) {
		t.Errorf("services without a health check: %v, want %v", withoutOne, sorted(wantWithout))
	}
}

func TestQuickstartCompose_HealthchecksUseTheImagesOwnProbes(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	stages := sourceStages(t)
	// ork and orker are distroless: no shell, so the probe is their own
	// binary, at the path their Dockerfile target installs it.
	for _, name := range []string{"ork", "orker"} {
		entry := entrypointOf(t, stageNamed(t, stages, name))
		want := []string{"CMD", entry[0], "--healthcheck"}
		if got := doc.service(t, name).Healthcheck.Test; !slices.Equal(got, want) {
			t.Errorf("service %s health check is %v, want %v: the image has no shell and no other tool", name, got, want)
		}
	}
	// And the engine's API, and the web UI it serves, are on the port its
	// image exposes.
	expose := stageNamed(t, stages, "ork").all("EXPOSE")
	if len(expose) != 1 {
		t.Fatalf("the ork target has %d EXPOSE instructions, want 1", len(expose))
	}
	if addr, want := doc.service(t, "ork").Environment["ORK_HTTP_ADDR"], "0.0.0.0:"+expose[0].args; addr != want {
		t.Errorf("ORK_HTTP_ADDR is %q, but the image exposes %s (want %q)", addr, expose[0].args, want)
	}
	if !slices.Equal(doc.service(t, "ork").Ports, []string{"127.0.0.1:${ORKSTACK_API_PORT-8080}:" + expose[0].args}) {
		t.Errorf("the ork service publishes %v, but its image exposes %s", doc.service(t, "ork").Ports, expose[0].args)
	}
}

// TestQuickstartCompose_TheBrowserHasOneOrigin: the engine serves the web UI
// on its own published port, so the page, the API it calls and the
// WebSockets it opens share one origin, which the bridge admits by default.
// No service serves the UI apart from the engine, and nothing configures the
// browser's way to it: no allowed origins, no second port, no engine URL.
func TestQuickstartCompose_TheBrowserHasOneOrigin(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	if _, ok := doc.Services["ui"]; ok {
		t.Error("compose.yaml declares a ui service; the engine serves the UI, built into ork")
	}
	if origins, ok := doc.service(t, "ork").Environment["ORK_WS_ALLOWED_ORIGINS"]; ok {
		t.Errorf("the engine sets ORK_WS_ALLOWED_ORIGINS=%q; the UI is on the engine's own origin, "+
			"which the bridge's default admits, and any other origin it named would be one more the bridge trusts", origins)
	}
	if _, ok := doc.service(t, "ork").Environment["ORK_UI_DIR"]; ok {
		t.Error("the engine sets ORK_UI_DIR; the quickstart serves the UI built into ork")
	}
	text := string(readRepoFile(t, composePath))
	for _, gone := range []string{"ORKSTACK_UI_PORT", "ENGINE_API_URL", "PUBLIC_ENGINE_WS_URL"} {
		if strings.Contains(text, gone) {
			t.Errorf("compose.yaml names %s, which belonged to the UI's own server; the engine serves the UI now", gone)
		}
	}
}

func TestQuickstartCompose_StartupFollowsHealth(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	const healthy, started, done = "service_healthy", "service_started", "service_completed_successfully"
	want := map[string]map[string]string{
		"activities": {"registry": healthy},
		"ork": {"temporal": healthy, "seaweedfs": healthy, "activities": done, "identity": done, "dex": healthy,
			"seed": done},
		// The seed step writes into the brokers and Vault once they answer,
		// and Vault's login trusts the key the identity step publishes.
		"seed": {"nats": healthy, "moto": healthy, "vault": healthy, "identity": done},
		// A forwarder joins its service's network, which exists once that
		// service's container has started.
		"registry-forward": {"registry": healthy, "ork": started},
		"dex-forward":      {"dex": healthy, "ork": started},
		"engine-forward":   {"ork": healthy},
		"moto-forward":     {"moto": healthy, "ork": started},
		"vault-forward":    {"vault": healthy, "ork": started},
		// The Orker asks its engine at boot, on the API's published port, and
		// waits for the push step, which writes its configuration, and for
		// the seed step, after which Vault's CA it reads is the one served.
		"orker": {"temporal": healthy, "seaweedfs": healthy, "identity": done, "ork": healthy,
			"activities": done, "seed": done, "orker-store-key": done},
		// The Orker's key is granted on the store once it serves, with the
		// secret the identity step made.
		"orker-store-key": {"seaweedfs": healthy, "identity": done},
		"dex":             {"identity": done},
		// The release step asks until the Orker has registered.
		"release": {"engine-forward": started, "ork": healthy, "orker": healthy},
		// The Collector and Grafana send to and read from the kit's
		// backends; Loki has no probe (above), so its start is what is seen.
		"otel-collector": {"loki": started, "tempo": healthy, "prometheus": healthy},
		"grafana":        {"loki": started, "tempo": healthy, "prometheus": healthy},
		// orkctl depends on nothing but engine-forward's network, and the
		// alias runs it with --no-deps: `docker compose run` would otherwise
		// start what it depends on, the one-shot steps included, every time.
	}
	for _, name := range doc.serviceNames() {
		got := map[string]string{}
		for dependency, condition := range doc.Services[name].DependsOn {
			got[dependency] = condition.Condition
			if _, ok := doc.Services[dependency]; !ok {
				t.Errorf("service %s depends on %s, which the file does not declare", name, dependency)
			}
		}
		if wants := want[name]; !maps.Equal(got, wants) {
			t.Errorf("service %s depends on %v, want %v", name, got, wants)
		}
	}
	// A restarted service has a new network namespace; a service in the
	// old one would be cut off, so it restarts with the service it joins.
	// The Orker restarts with the engine, as it would on a host: its first
	// boot asks the engine.
	joins := map[string]string{"registry-forward": "ork", "dex-forward": "ork", "moto-forward": "ork", "vault-forward": "ork", "orker": "ork"}
	for joiner, service := range joins {
		if !doc.service(t, joiner).DependsOn[service].Restart {
			t.Errorf("%s does not restart with %s (depends_on: %s: restart: true)", joiner, service, service)
		}
	}
	for name, svc := range doc.Services {
		for dependency, condition := range svc.DependsOn {
			if condition.Restart && joins[name] != dependency {
				t.Errorf("service %s restarts with %s; only a service that joins another's network does", name, dependency)
			}
		}
	}
}

func TestQuickstartCompose_TheOrkerOutlastsItsContainersGrace(t *testing.T) {
	t.Parallel()
	orkerService := loadCompose(t).service(t, "orker")
	grace, err := time.ParseDuration(orkerService.StopGracePeriod)
	must.OKf(t, err, "stop_grace_period %q", orkerService.StopGracePeriod)
	// The quickstart's Orker stops with a minute's grace, so `docker compose
	// down` never waits a day; Docker kills it after stop_grace_period, which
	// must cover that grace and the hand-back of what still runs.
	stopGrace, err := time.ParseDuration(orkerService.Environment["ORK_ORKER_STOP_GRACE"])
	must.OKf(t, err, "the orker's ORK_ORKER_STOP_GRACE %q", orkerService.Environment["ORK_ORKER_STOP_GRACE"])
	if stopGrace != time.Minute {
		t.Errorf("the quickstart's ORK_ORKER_STOP_GRACE is %v, want 60s", stopGrace)
	}
	if need := stopGrace + orker.StopTimeoutTail; grace < need || grace != 15*time.Minute {
		t.Errorf("stop_grace_period is %v, want 15m, at least the stop grace plus the stop's tail (%v)", grace, need)
	}
	if !orkerService.Init {
		t.Error("the orker has no init: true; a task container it kills would leave a zombie in a process that is not PID 1-aware")
	}
}

func TestQuickstartCompose_OrkctlIsBuiltNotStartedReadOnly(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	cli := doc.service(t, "orkctl")
	// `up` builds it, so an update rebuilds it with the rest, and starts no
	// container of it: `docker compose run --rm --no-deps orkctl` does.
	if cli.Scale == nil || *cli.Scale != 0 {
		t.Errorf("scale %v, want 0: `up` must not start a command-line tool", cli.Scale)
	}
	if !slices.Equal(cli.Volumes, []string{"./:/work:ro", "admin-token:/admin:ro"}) {
		t.Errorf("volumes %v, want only the checkout at /work and the admin's token, both read-only", cli.Volumes)
	}
	if file := cli.Environment["ORK_TOKEN_FILE"]; file != "/admin/admin.token" {
		t.Errorf("ORK_TOKEN_FILE is %q, want the admin's token, /admin/admin.token", file)
	}
	if len(cli.Ports) != 0 {
		t.Errorf("orkctl publishes %v", cli.Ports)
	}
	// It runs where the Dockerfile's target starts it, against the engine by
	// its service name.
	if want := stageNamed(t, sourceStages(t), "orkctl").all("WORKDIR"); len(want) != 1 || cli.WorkingDir != want[0].args {
		t.Errorf("working_dir is %q, but the orkctl image's WORKDIR is %v", cli.WorkingDir, want)
	}
	if cli.WorkingDir != "/work" {
		t.Errorf("working_dir is %q, want /work, where the checkout is mounted", cli.WorkingDir)
	}
	// orkctl presents its token only to https or loopback http, so it runs in
	// engine-forward's network, where the engine's API is on 127.0.0.1.
	if server := cli.Environment["ORK_SERVER"]; server != "http://127.0.0.1:8080" {
		t.Errorf("ORK_SERVER is %q, want http://127.0.0.1:8080 (the engine, through engine-forward)", server)
	}
	if mode := cli.Other["network_mode"]; mode != "service:engine-forward" {
		t.Errorf("orkctl runs in network %v, want service:engine-forward", mode)
	}
}

// TestQuickstartCompose_EveryOrkSettingIsARealOne: a misspelled ORK_* name is
// silently ignored by the process, so the file's environment is checked
// against the schema the binaries read.
func TestQuickstartCompose_EveryOrkSettingIsARealOne(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	reads := map[string]config.Binary{"ork": config.BinaryOrk, "orker": config.BinaryOrker}
	for _, name := range []string{"ork", "orker"} {
		for _, key := range sortedKeys(doc.Services[name].Environment) {
			if !strings.HasPrefix(key, "ORK_") {
				continue
			}
			setting, ok := config.Lookup(key)
			if !ok {
				t.Errorf("service %s sets %s, which is no setting of ork or orker", name, key)
				continue
			}
			if binary := reads[name]; !slices.Contains(setting.Binaries, binary) {
				t.Errorf("service %s sets %s, which the %s binary does not read (it is read by %v)", name, key, binary, setting.Binaries)
			}
		}
	}
	// orkctl reads ORK_SERVER, which is the CLI's and not in the daemons'
	// schema; the file may set it only on the orkctl service.
	if _, ok := config.Lookup("ORK_SERVER"); ok {
		t.Error("ORK_SERVER is now a daemon setting; update the orkctl service of this test")
	}
	// orkctl, in its own service and in the release step, reads ORK_SERVER
	// and ORK_TOKEN_FILE.
	cliReads := map[string]bool{"ORK_SERVER": true, "ORK_TOKEN_FILE": true}
	// The seed step runs scripts/dev-seed.sh, which reads its ORK_DEV_ settings.
	seedScript := string(readRepoFile(t, "scripts/dev-seed.sh"))
	for _, name := range doc.serviceNames() {
		for key := range doc.Services[name].Environment {
			seedReads := name == "seed" && strings.HasPrefix(key, "ORK_DEV_") && strings.Contains(seedScript, "${"+key)
			if strings.HasPrefix(key, "ORK_") && name != "ork" && name != "orker" && !seedReads &&
				!((name == "orkctl" || name == "release") && cliReads[key]) {
				t.Errorf("service %s sets %s, which no process of it reads", name, key)
			}
		}
	}
	// The health check reads the admin listener, which must be there to read.
	for _, name := range []string{"ork", "orker"} {
		if addr := doc.service(t, name).Environment["ORK_ADMIN_ADDR"]; !strings.HasPrefix(addr, "127.0.0.1:") {
			t.Errorf("service %s: ORK_ADMIN_ADDR is %q; the admin listener serves the health check inside the container and is never published, so it binds loopback", name, addr)
		}
	}
}

// mappingValue is the value of key in a YAML mapping node, or nil.
func mappingValue(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

// smokeVariable is the variable deploy/release-smoke.yaml names a release
// image by, as scripts/quickstart-smoke.sh exports it: SMOKE_<NAME>_IMAGE.
func smokeVariable(image string) string {
	return "SMOKE_" + strings.ToUpper(strings.ReplaceAll(image, "-", "_")) + "_IMAGE"
}

// TestReleaseSmokeOverride_RunsOnlyTheReleasesImages: the release smoke's
// override turns every service compose.yaml builds into the release image the
// smoke pushed, so `up --no-build` runs the release's own bytes, the engine
// pins the release's activities, and nothing of the checkout is built.
func TestReleaseSmokeOverride_RunsOnlyTheReleasesImages(t *testing.T) {
	t.Parallel()
	const path = "deploy/release-smoke.yaml"
	doc := loadCompose(t)
	var file yaml.Node
	if err := yaml.Unmarshal(readRepoFile(t, path), &file); err != nil || len(file.Content) != 1 {
		t.Fatalf("%s: %v", path, err)
	}
	services := mappingValue(file.Content[0], "services")
	if services == nil {
		t.Fatalf("%s has no services", path)
	}
	named := map[string]bool{}
	for i := 0; i+1 < len(services.Content); i += 2 {
		name := services.Content[i].Value
		if _, ok := doc.Services[name]; !ok {
			t.Errorf("%s overrides %s, which compose.yaml does not declare", path, name)
		}
	}
	// The Orker verifies a signature with its own registry client, on the
	// host's network, where the registry is published under the name the
	// catalog uses: no forwarder of the smoke's own.
	if !slices.Contains(doc.service(t, "registry").Ports, "127.0.0.1:${ORKSTACK_REGISTRY_PORT-5002}:5000") {
		t.Errorf("the registry is not published on 127.0.0.1:${ORKSTACK_REGISTRY_PORT-5002}, where the Orker verifies a signature")
	}
	for _, name := range doc.serviceNames() {
		if doc.Services[name].Build == nil {
			continue
		}
		override := mappingValue(services, name)
		if slices.Contains(quickstartToolServices, name) {
			// No release publishes these; the smoke builds them before its
			// `up --no-build`, and the override leaves them alone.
			if override != nil {
				t.Errorf("%s overrides %s, a quickstart helper no release publishes", path, name)
			}
			continue
		}
		if build := mappingValue(override, "build"); build == nil || build.Tag != "!reset" {
			t.Errorf("%s does not reset %s's build (build: !reset null), so the smoke would run what the checkout builds", path, name)
		}
		image := mappingValue(override, "image")
		want := "${" + smokeVariable(name) + ":?"
		if image == nil || !strings.HasPrefix(image.Value, want) || !strings.HasSuffix(image.Value, "}") {
			t.Errorf("%s runs %s as %v, want the required variable %s...}", path, name, image, want)
			continue
		}
		named[name] = true
	}
	// Every image a release publishes, which the quickstart builds and runs
	// (the source images where a source names them), is run as the release
	// built it.
	if got, want := sorted(slices.Collect(maps.Keys(named))), dist.Images(); !slices.Equal(got, want) {
		t.Errorf("%s runs %v, want every image the quickstart runs %v", path, got, want)
	}
	smoke := string(readRepoFile(t, "scripts/quickstart-smoke.sh"))
	if !strings.Contains(smoke, `variable="SMOKE_$(tr 'a-z-' 'A-Z_' <<<"$name")_IMAGE"`) {
		t.Error("scripts/quickstart-smoke.sh does not export SMOKE_<NAME>_IMAGE for each image, as the override reads them")
	}
	if want := "dc build " + strings.Join(quickstartToolServices, " "); !strings.Contains(smoke, want) {
		t.Errorf("scripts/quickstart-smoke.sh does not build the quickstart's helpers before `up --no-build` (%q)", want)
	}
	// The engine pins the release's activities, and the push has nothing to do.
	catalog := mappingValue(mappingValue(mappingValue(services, "ork"), "environment"), "ORK_ACTIVITY_CATALOG")
	if catalog == nil {
		t.Fatalf("%s does not set the engine's catalog", path)
	}
	for _, name := range dist.ActivityNames() {
		if want := name + ": ${" + smokeVariable(dist.ActivityPrefix+name) + ":?}"; !strings.Contains(catalog.Value, want) {
			t.Errorf("the smoke's catalog does not say %q", want)
		}
	}
	// It only names the release's own orker image as the reach probe image.
	if command := mappingValue(mappingValue(services, "activities"), "command"); command == nil ||
		len(command.Content) != 1 || strings.Contains(command.Content[0].Value, "docker") ||
		!strings.Contains(command.Content[0].Value, "/orker-config/orker.yaml") {
		t.Errorf("%s leaves the activities step pushing what the checkout built, or writes the Orker no configuration", path)
	}
	if pinned := mappingValue(mappingValue(mappingValue(services, "activities"), "environment"), "ORKER_PINNED"); pinned == nil ||
		pinned.Value != "${"+smokeVariable("orker")+":?}" {
		t.Errorf("%s does not name the release's orker image as the probe image", path)
	}
}

// TestDevStack_SetsTheStoresKey: no binary falls back to the development key, so
// each way the development stack starts one sets it, and the store refuses any
// other. A place that missed it would fail at boot, which is loud, and this
// names it first.
func TestDevStack_SetsTheStoresKey(t *testing.T) {
	stack := string(readRepoFile(t, "scripts/stack.sh"))
	for _, want := range []string{
		`echo "    access_key: ` + s3bucket.DevAccessKey + `"`,
		`echo "    secret_key: ` + s3bucket.DevSecretKey + `"`,
	} {
		if !strings.Contains(stack, want) {
			t.Errorf("scripts/stack.sh does not write %s into the file both binaries read", want)
		}
	}
	makefile := string(readRepoFile(t, "Makefile"))
	for _, want := range []string{
		"run-ork run-orker: export ORK_S3_ACCESS_KEY ?= " + s3bucket.DevAccessKey,
		"run-ork run-orker: export ORK_S3_SECRET_KEY ?= " + s3bucket.DevSecretKey,
	} {
		if !strings.Contains(makefile, want+"\n") {
			t.Errorf("Makefile has no line %q", want)
		}
	}
	// proof.sh gives its stack gates the key; the observability gate, which
	// starts both binaries itself, can also be run directly.
	for _, path := range []string{"scripts/proof.sh", "scripts/proof-observability.sh"} {
		script := string(readRepoFile(t, path))
		for _, want := range []string{
			`ORK_S3_ACCESS_KEY="${ORK_S3_ACCESS_KEY:-` + s3bucket.DevAccessKey + `}"`,
			`ORK_S3_SECRET_KEY="${ORK_S3_SECRET_KEY:-` + s3bucket.DevSecretKey + `}"`,
		} {
			if !strings.Contains(script, want) {
				t.Errorf("%s does not set %s", path, want)
			}
		}
	}
}

// pinFile is the one image reference a pin file holds, its comments aside.
func pinFile(t *testing.T, path string) string {
	t.Helper()
	var refs []string
	for _, line := range strings.Split(string(readRepoFile(t, path)), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			refs = append(refs, line)
		}
	}
	if len(refs) != 1 {
		t.Fatalf("%s holds %d image references, want 1", path, len(refs))
	}
	return refs[0]
}

// TestQuickstartCompose_RetiresRunsAndExportsTelemetry: the quickstart runs
// what a deployment would and the product's defaults leave off (DF-4, DF-5):
// run retention enforced at a day's maximum with the artifact GC deleting,
// webhooks deliverable to Docker's bridge networks, and every signal of ork
// and orker pushed to the observability kit's Collector, whose services and
// files are the development stack's own.
func TestQuickstartCompose_RetiresRunsAndExportsTelemetry(t *testing.T) {
	t.Parallel()
	doc := loadCompose(t)
	ork := doc.service(t, "ork").Environment
	for key, want := range map[string]string{
		"ORK_CLEANUP_ENABLED":         "true",
		"ORK_CLEANUP_ARTIFACT_GC":     "delete",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel-collector:4318",
	} {
		if got := ork[key]; got != want {
			t.Errorf("the engine's %s is %q, want %q", key, got, want)
		}
	}
	// Webhooks may be delivered to the stack's own network, on its own
	// subnet, and to no other private network of the host.
	config := doc.Networks["default"].IPAM.Config
	if len(config) != 1 || config[0].Subnet == "" {
		t.Fatalf("the default network declares subnets %v, want one", config)
	}
	if got, want := ork["ORK_WEBHOOK_ALLOWED_NETWORKS"], config[0].Subnet; got != want {
		t.Errorf("the engine delivers webhooks to %q, want the stack's own subnet alone, %q", got, want)
	}
	// One private subnet of its own, which a reader may move.
	m := regexp.MustCompile(`^\$\{ORKSTACK_SUBNET-(.+)\}$`).FindStringSubmatch(config[0].Subnet)
	if m == nil {
		t.Fatalf("the default network's subnet is %q, want ${ORKSTACK_SUBNET-<prefix>}", config[0].Subnet)
	}
	if prefix, err := netip.ParsePrefix(m[1]); err != nil || !prefix.Addr().IsPrivate() || prefix.Bits() < 16 ||
		prefix != prefix.Masked() {
		t.Errorf("the stack's default subnet %q is not one private network of at most a /16 (%v)", m[1], err)
	}
	// The receiver the example webhook posts to is on that network alone,
	// publishes nothing, and runs an image pinned by digest.
	receiver := doc.service(t, "webhook-receiver")
	if len(receiver.Ports) != 0 || receiver.Other["network_mode"] != nil || receiver.Other["networks"] != nil {
		t.Errorf("the webhook receiver publishes %v or leaves the default network (%v, %v)",
			receiver.Ports, receiver.Other["network_mode"], receiver.Other["networks"])
	}
	if !regexp.MustCompile(`^[^@]+:[^@]+@sha256:[0-9a-f]{64}$`).MatchString(receiver.Image) {
		t.Errorf("the webhook receiver runs %q, want an image pinned by tag and digest", receiver.Image)
	}
	if len(doc.Networks) != 1 {
		t.Errorf("networks %v, want the default network alone", slices.Sorted(maps.Keys(doc.Networks)))
	}
	if !strings.Contains(strings.Join(doc.service(t, "release").Command, " "), "orkctl admin retention set 24h --yes") {
		t.Errorf("the release step does not set the maximum run retention to a day: %v", doc.service(t, "release").Command)
	}
	// The Orker is on the host's network: it reaches the Collector where it
	// is published.
	collector := doc.service(t, "otel-collector").Ports
	if len(collector) != 1 {
		t.Fatalf("the Collector publishes %v, want one port", collector)
	}
	published := splitColon(collector[0])
	if len(published) != 3 || published[0] != "127.0.0.1" || published[2] != "4318" {
		t.Fatalf("the Collector publishes %q, want 127.0.0.1:<port>:4318", collector[0])
	}
	orker := doc.service(t, "orker").Environment
	if got, want := orker["OTEL_EXPORTER_OTLP_ENDPOINT"], "http://127.0.0.1:"+published[1]; got != want {
		t.Errorf("the Orker's OTEL_EXPORTER_OTLP_ENDPOINT is %q, want %q, where the Collector is published", got, want)
	}
	for _, env := range []map[string]string{ork, orker} {
		for _, signal := range []string{"OTEL_METRICS_EXPORTER", "OTEL_LOGS_EXPORTER", "OTEL_TRACES_EXPORTER"} {
			if env[signal] != "otlp" {
				t.Errorf("%s is %q, want otlp: every signal is exported", signal, env[signal])
			}
		}
	}
	// The kit runs the development stack's files: its volumes are the dev
	// stack's, with paths from the repository's root.
	dev := parseCompose(t, devComposePath, readRepoFile(t, devComposePath))
	for _, name := range slices.Sorted(maps.Keys(observabilityKit)) {
		want := []string{}
		for _, volume := range dev.service(t, name).Volumes {
			want = append(want, strings.Replace(volume, "./observability/", "./deploy/observability/", 1))
		}
		if got := doc.service(t, name).Volumes; !slices.Equal(got, want) {
			t.Errorf("service %s mounts %v, want the development stack's %v", name, got, want)
		}
		if got, want := doc.service(t, name).Command, dev.service(t, name).Command; !slices.Equal(got, want) {
			t.Errorf("service %s runs %v, want the development stack's %v", name, got, want)
		}
	}
}

// TestQuickstartCompose_EncryptsOnlyWhatANamespaceSelects: the quickstart's
// engine has payload encryption in force as `make up`'s has: its own engine
// key from the identity step, Moto declared as the provider aws on the
// engine's own 127.0.0.1 (a provider reaches http only at a loopback
// address), and Vault as the provider vault over its TLS, and two keys
// allowed, the ones examples/automation/encrypted.ork.yaml and
// encrypted_vault.ork.yaml select. Encryption is not turned off, and nothing
// selects a key but those documents, so every other namespace's runs stay in
// plaintext. The Orker declares the same providers.
func TestQuickstartCompose_EncryptsOnlyWhatANamespaceSelects(t *testing.T) {
	doc := loadCompose(t)
	env := doc.service(t, "ork").Environment
	if v, ok := env["ORK_PAYLOAD_ENCRYPTION_ENABLED"]; ok && v != "true" {
		t.Errorf("ORK_PAYLOAD_ENCRYPTION_ENABLED = %q, want it unset or true", v)
	}
	if got := env["ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES"]; got != "/identity/engine-payload.key" {
		t.Errorf("ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES = %q, want the identity step's /identity/engine-payload.key", got)
	}
	const keys = "aws arn:aws:iam::123456789012:role/orkstack-dev-payload-keys alias/orkstack-dev," +
		"vault orkstack-payload-keys transit/orkstack-dev"
	if got := env["ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS"]; got != keys {
		t.Errorf("ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS = %q, want %q", got, keys)
	}
	const moto = "http://127.0.0.1:${ORKSTACK_MOTO_LOOPBACK_PORT-4567}"
	providers := env["ORK_PROVIDERS"]
	for _, want := range []string{"type: aws", "region: us-east-1", "sts_endpoint: " + moto, "endpoint: " + moto,
		"type: vault", "address: https://127.0.0.1:${ORKSTACK_VAULT_PORT-8200}", "audience: vault.orkstack.invalid",
		"ca_file: /vault-tls/vault-ca.pem"} {
		if !strings.Contains(providers, want) {
			t.Errorf("ORK_PROVIDERS lacks %q:\n%s", want, providers)
		}
	}
	if got := doc.service(t, "orker").Environment["ORK_PROVIDERS"]; got != providers {
		t.Errorf("the Orker declares the providers\n%s\nwant the engine's\n%s", got, providers)
	}
	forward := doc.service(t, "moto-forward")
	if got := forward.Other["network_mode"]; got != "service:ork" {
		t.Errorf("moto-forward's network_mode = %v, want service:ork", got)
	}
	if want := []string{"TCP4-LISTEN:${ORKSTACK_MOTO_LOOPBACK_PORT-4567},bind=127.0.0.1,fork,reuseaddr", "TCP:moto:5000"}; !slices.Equal(forward.Command, want) {
		t.Errorf("moto-forward runs %v, want %v", forward.Command, want)
	}
	vault := doc.service(t, "vault-forward")
	if got := vault.Other["network_mode"]; got != "service:ork" {
		t.Errorf("vault-forward's network_mode = %v, want service:ork", got)
	}
	if want := []string{"TCP4-LISTEN:${ORKSTACK_VAULT_PORT-8200},bind=127.0.0.1,fork,reuseaddr", "TCP:vault:8200"}; !slices.Equal(vault.Command, want) {
		t.Errorf("vault-forward runs %v, want %v", vault.Command, want)
	}
	if registry := doc.service(t, "registry-forward"); forward.Image != registry.Image {
		t.Errorf("moto-forward's image %q, want registry-forward's %q", forward.Image, registry.Image)
	}
}

// TestCompose_GrafanaViewerCanOpenATrace: a trace link in the kit's Grafana
// (an exemplar, a log line's trace_id, a row of the run dashboard's spans)
// opens Explore, and Grafana gives Explore to no Viewer unless
// viewers_can_edit is on, so without it the anonymous visitor clicks a trace
// and nothing opens. The visitor stays a Viewer: the setting lets a Viewer
// explore and edit a panel in the browser, never save.
func TestCompose_GrafanaViewerCanOpenATrace(t *testing.T) {
	t.Parallel()
	want := map[string]string{
		"GF_AUTH_ANONYMOUS_ENABLED":  "true",
		"GF_AUTH_ANONYMOUS_ORG_ROLE": "Viewer",
		"GF_USERS_VIEWERS_CAN_EDIT":  "true",
	}
	for name, path := range map[string]string{"quickstart": composePath, "dev": devComposePath} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := parseCompose(t, path, readRepoFile(t, path)).service(t, "grafana").Environment
			for _, key := range sortedKeys(want) {
				if got := env[key]; got != want[key] {
					t.Errorf("%s: grafana %s = %q; want %q", path, key, got, want[key])
				}
			}
		})
	}
}
