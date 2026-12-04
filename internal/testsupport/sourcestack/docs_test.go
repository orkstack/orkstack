package sourcestack

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/automation"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

func envLookup(env []string) func(string) (string, bool) {
	m := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		m[k] = v
	}
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

// TestSettings_BootParsersAcceptThem: a stack's settings are what ork and
// orker accept at boot, and mean what the stack relies on.
func TestSettings_BootParsersAcceptThem(t *testing.T) {
	es, err := eventsources.SettingsFromEnv(envLookup(EngineEnv()))
	if err != nil {
		t.Fatalf("the engines' event-source settings are refused: %v", err)
	}
	if !es.Enabled {
		t.Fatalf("event sources are not enabled: %+v", es)
	}
	get := envLookup(OrkerEnv(2, "localhost:5001/orkstack-test/orker-evs-probe@sha256:"+strings.Repeat("a", 64)))
	getenv := func(k string) string { v, _ := get(k); return v }
	sh, err := orker.SourceHostSettingsFromEnv(getenv, "http://127.0.0.1:1")
	if err != nil {
		t.Fatalf("the source hosts' settings are refused: %v", err)
	}
	if sh.MaxInstances != 2 || sh.ProbeImage == "" {
		t.Fatalf("source host settings %+v; want 2 instances and the probe image", sh)
	}
}

// TestDocs_Parse: every Orkflow a stack's callers create compiles, and every
// source document they create parses.
func TestDocs_Parse(t *testing.T) {
	for name, doc := range map[string]string{"on-message": EchoOrkflowYAML("on-message"), "on-order": OrderOrkflowYAML} {
		if _, err := dsl.Compile([]byte(doc)); err != nil {
			t.Errorf("Orkflow %s: %v", name, err)
		}
	}
	const image = "localhost:5001/orkstack-test/service-bash:dev"
	for name, keys := range map[string]string{"orders": "instances: 1\n", "mapped": MappedSourceKeys,
		"broken": BehaviourKeys(1, "fatal,reach:127.0.0.1:9;10.0.0.1:80"), "spare": PoolKeys(1, SparePool)} {
		if _, err := automation.ParseEventSourceFile([]byte(SourceDocYAML(name, "on-message", image, keys))); err != nil {
			t.Errorf("source %s: %v", name, err)
		}
	}
}
