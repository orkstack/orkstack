//go:build unix

package orker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestBootSecretsStorage_SiblingsBootTogether: several Orkers share one
// host's storage root, each under its own id, and two of them may boot at
// the same moment. Each boot touches only what is its own: neither removes
// a directory the other is putting in place, so both boot.
func TestBootSecretsStorage_SiblingsBootTogether(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	probe := func(func(context.Context, string) error) identityStorageProbe {
		return storageProbe(t, "", "", map[string]bool{root: true}, nil)
	}
	for round := range 300 {
		var wg sync.WaitGroup
		start := make(chan struct{})
		errs := make([]error, 2)
		for i := range errs {
			a := NewActivitiesWithOptions(nil, Options{OrkerID: fmt.Sprintf("sibling-%d-%d", round, i), SecretsDir: root})
			a.storageProbe = probe
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = a.bootSecretsStorage(context.Background(), t.TempDir())
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("round %d: Orker %d's boot, beside its sibling's: %v", round, i, err)
			}
		}
	}
}

// TestOwnIdentityTemp: a boot reaps only the temporary names made for its
// own directory, exactly.
func TestOwnIdentityTemp(t *testing.T) {
	for entry, want := range map[string]bool{
		".ork-identity-new-orker-a.123":     true,
		".ork-identity-new-orker-a.1":       true,
		".ork-identity-new-orker-a.":        false,
		".ork-identity-new-orker-a.12x":     false,
		".ork-identity-new-orker-a-b.123":   false,
		".ork-identity-new-orker-b.123":     false,
		".ork-identity-new-123":             false,
		"orker-a":                           false,
		".ork-identity-new-orker-a.123.456": false,
		".ork-identity-new-orker-a.b.123":   false,
	} {
		if got := ownIdentityTemp(entry, "orker-a"); got != want {
			t.Errorf("ownIdentityTemp(%q, orker-a) = %v, want %v", entry, got, want)
		}
	}
	if !ownIdentityTemp(".ork-identity-new-a.b.123", "a.b") {
		t.Error("a name with a dot of its own is not matched")
	}
}

// TestChooseSecretsStorage_SiblingsMakeTheRootTogether: two Orkers booting
// at the same moment on a host where the memory root does not exist yet
// both make it, or find the other made it, and both choose it.
func TestChooseSecretsStorage_SiblingsMakeTheRootTogether(t *testing.T) {
	for round := range 300 {
		run := t.TempDir()
		probe := storageProbe(t, run, "", map[string]bool{run: true}, nil)
		var wg sync.WaitGroup
		start := make(chan struct{})
		got := make([]identityStorageChoice, 2)
		errs := make([]error, 2)
		for i := range got {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				got[i], errs[i] = chooseSecretsStorage(context.Background(), "memory", probe)
			}()
		}
		close(start)
		wg.Wait()
		for i := range got {
			if errs[i] != nil || got[i].Kind != identityStorageMemory {
				t.Fatalf("round %d: Orker %d chose %+v, %v beside its sibling", round, i, got[i], errs[i])
			}
		}
	}
}

// TestIdentityDirName_RefusesATemporaryName: an id that begins as a
// temporary directory's name would be taken for one by a sibling's boot,
// and its directory removed, so it names none.
func TestIdentityDirName_RefusesATemporaryName(t *testing.T) {
	for _, id := range []string{".ork-identity-new-x.5", identityTempPrefix} {
		if name, err := identityDirName(id); err == nil {
			t.Errorf("identityDirName(%q) = %q, want it refused", id, name)
		}
	}
	if _, err := identityDirName(".ork-identity-ne"); err != nil {
		t.Errorf("a name that is not a temporary one: %v", err)
	}
}

// TestRemakeStorage_LeavesASiblingsRoot: a remake whose check fails never
// removes the shared root, where a sibling may be putting its own directory.
func TestRemakeStorage_LeavesASiblingsRoot(t *testing.T) {
	run := t.TempDir()
	root := filepath.Join(run, secretsStorageStem)
	choice := identityStorageChoice{Dir: root, Kind: identityStorageMemory, Auto: true, Setting: secretsDirSetting, MemoryOnly: true}
	// The parent is memory, the root a remake makes is not: it fails.
	probe := storageProbe(t, run, "", map[string]bool{run: true}, nil)
	probe.memoryBacked = func(path string) (bool, error) { return path == run, nil }
	if made, err := remakeStorage(&choice, probe); made || err == nil {
		t.Fatalf("made %t, %v; want the remade root refused", made, err)
	}
	if _, err := os.Lstat(root); err != nil {
		t.Fatalf("the remake removed the shared root: %v", err)
	}
}

// TestStorageIDFailure_AtBoot: an Orker that keeps storage and whose id
// cannot name its directory is refused by Boot, once, as an invalid id
// naming the setting; one that keeps none boots past the check.
func TestStorageIDFailure_AtBoot(t *testing.T) {
	cfg := DefaultIdentityConfig()
	for _, c := range []struct {
		name string
		opts Options
	}{
		{"temporary-looking id, secrets", Options{OrkerID: ".ork-identity-new-x.5", SecretsDir: "memory"}},
		{"dot, secrets", Options{OrkerID: ".", SecretsDir: "memory"}},
		{"backslash, identity", Options{OrkerID: `a\b`, Identity: &cfg}},
	} {
		c.opts.WorkRoot, c.opts.Runtime = t.TempDir(), &reapRecorder{labelled: map[string]int{}}
		a := NewActivitiesWithOptions(nil, c.opts)
		err := a.Boot(context.Background())
		a.Close()
		if err == nil || !strings.Contains(err.Error(), "ORKER_ID_INVALID") || !strings.Contains(err.Error(), OrkerIDVar) {
			t.Errorf("%s: Boot = %v; want ORKER_ID_INVALID naming %s", c.name, err, OrkerIDVar)
		}
	}
	if err := NewActivitiesWithOptions(nil, Options{OrkerID: ".ork-identity-new-x.5"}).storageIDFailure(); err != nil {
		t.Fatalf("no storage kept, nothing to name: %v", err)
	}
}
