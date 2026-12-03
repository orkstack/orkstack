package orker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// TestBootServiceStorage: a source host keeps its services' files where its
// identity files are, when that is memory; on disk, or with nowhere at all, it
// boots and is unfit, saying so. An Orker that hosts none chooses nothing.
func TestBootServiceStorage(t *testing.T) {
	for name, tc := range map[string]struct {
		hosts  bool
		choice identityStorageChoice
		want   string
	}{
		"memory":          {true, identityStorageChoice{Dir: "/run/user/1/orkstack", Kind: identityStorageMemory}, "/run/user/1/orkstack"},
		"disk":            {true, identityStorageChoice{Dir: "/var/lib/orkstack", Kind: identityStorageDisk}, ""},
		"the work root":   {true, identityStorageChoice{Kind: identityStorageDisk}, ""},
		"hosts no source": {false, identityStorageChoice{Dir: "/run/user/1/orkstack", Kind: identityStorageMemory}, ""},
	} {
		h := newPolicyHarness(t)
		a := &Activities{dispatcher: h.d}
		if tc.hosts {
			a.sourceHost = SourceHostSettings{MaxInstances: 1}
		}
		h.d.identityStorage.Store(&tc.choice)
		a.bootServiceStorage(t.Context(), t.TempDir())
		if got := a.services.storageDir(); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// TestSwapsOn: a host swaps where its table has a device below its heading.
func TestSwapsOn(t *testing.T) {
	for table, want := range map[string]bool{
		"": false, "Filename\tType\tSize\tUsed\tPriority\n": false,
		"Filename\tType\tSize\tUsed\tPriority\n/dev/dm-1 partition 1024 0 -2\n": true,
	} {
		if got := swapsOn(table); got != want {
			t.Errorf("%q: %v", table, got)
		}
	}
}

// TestBootServiceStorage_ReapsAProviderWorkspaceLeftBehind: a provider
// operation's workspace an earlier process under this Orker's id left in its
// own directory (its token, its request) is gone after boot on every path an
// Orker that serves no identity takes: it hosts services and chooses the
// directory, or it hosts none and chooses nothing. A directory no Orker
// marked is left alone. (An Orker that serves identity reaps the same
// directory in bootIdentityStorage, before this runs.)
func TestBootServiceStorage_ReapsAProviderWorkspaceLeftBehind(t *testing.T) {
	for _, tc := range []struct {
		name          string
		hosts, marked bool
		gone          bool
	}{
		{"hosts services", true, true, true},
		{"hosts none", false, true, true},
		{"hosts none, unmarked", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPolicyHarness(t)
			h.d.OrkerID = "o-1"
			a := &Activities{dispatcher: h.d}
			if tc.hosts {
				a.sourceHost = SourceHostSettings{MaxInstances: 1}
			}
			shm := t.TempDir()
			a.storageProbe = func(func(context.Context, string) error) identityStorageProbe {
				return identityStorageProbe{uid: os.Getuid(), shmDir: shm,
					memoryBacked: func(string) (bool, error) { return true, nil },
					readable:     func(context.Context, string) error { return nil }}
			}
			own := filepath.Join(shm, "orkstack-"+strconv.Itoa(os.Getuid()), "o-1")
			left := filepath.Join(own, "provider-0123abcd", "ask", "lanes", "0")
			if err := os.MkdirAll(left, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(left, "token"), []byte("a-token-left-behind"), 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.marked {
				if err := os.WriteFile(filepath.Join(own, identityDirMarker), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			a.bootServiceStorage(t.Context(), t.TempDir())
			_, err := os.Lstat(filepath.Join(own, "provider-0123abcd"))
			if gone := errors.Is(err, os.ErrNotExist); gone != tc.gone {
				t.Fatalf("the leftover workspace gone = %t (%v); want %t", gone, err, tc.gone)
			}
			if tc.hosts && a.services.storageDir() == "" {
				t.Fatal("the host chose no storage")
			}
		})
	}
}
