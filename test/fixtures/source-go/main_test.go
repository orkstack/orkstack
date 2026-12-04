package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPublishMany_WritesExactSizeDistinctBodies(t *testing.T) {
	dir := t.TempDir()
	if err := publishMany(context.Background(), dir, 5, 64, 16, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	names, _ := filepath.Glob(dir + "/ready/*")
	if len(names) != 5 {
		t.Fatalf("%d ready, want 5: %v", len(names), names)
	}
	seen := map[string]bool{}
	for _, n := range names {
		b, err := os.ReadFile(n)
		if err != nil || len(b) != 64 {
			t.Fatalf("%s: %d bytes, err %v; want 64", n, len(b), err)
		}
		seen[string(b)] = true
	}
	if len(seen) != 5 {
		t.Fatalf("%d distinct bodies, want 5", len(seen))
	}
	if left, _ := filepath.Glob(dir + "/.publish-*"); len(left) != 0 {
		t.Fatalf("temporary files left behind: %v", left)
	}
}

func TestPublishMany_WaitsForRoomAndClearsDone(t *testing.T) {
	dir := t.TempDir()
	for _, d := range []string{"ready", "done"} {
		if err := os.MkdirAll(dir+"/"+d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	old := dir + "/done/old"
	if err := os.WriteFile(old, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A consumer that takes each ready message as it appears.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			names, _ := filepath.Glob(dir + "/ready/*")
			for _, n := range names {
				_ = os.Rename(n, dir+"/done/"+filepath.Base(n))
			}
			time.Sleep(time.Millisecond)
		}
	}()
	tctx, tcancel := context.WithTimeout(ctx, 10*time.Second)
	defer tcancel()
	if err := publishMany(tctx, dir, 40, 32, 2, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("an acknowledged body was not cleared: %v", err)
	}
}

func TestPublishMany_StopsWhenNoRoomComes(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := publishMany(ctx, dir, 10, 32, 2, time.Millisecond); err == nil {
		t.Fatal("want the context's error with nothing consuming")
	}
	if names, _ := filepath.Glob(dir + "/ready/*"); len(names) != 2 {
		t.Fatalf("%d ready, want the limit of 2", len(names))
	}
}

func TestPublishMany_RejectsBadArguments(t *testing.T) {
	for _, c := range []struct{ n, size, limit int }{{-1, 64, 1}, {1, 10, 1}, {1, 64, 0}} {
		if err := publishMany(context.Background(), t.TempDir(), c.n, c.size, c.limit, time.Millisecond); err == nil {
			t.Errorf("%+v: want an error", c)
		}
	}
}

func TestCounts_ReportsEachDirectory(t *testing.T) {
	dir := t.TempDir()
	if got := counts(dir); got != "ready=0 held=0 done=0 dead=0" {
		t.Fatalf("empty broker: %q", got)
	}
	if err := publishMany(context.Background(), dir, 3, 32, 16, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got := counts(dir); got != "ready=3 held=0 done=0 dead=0" {
		t.Fatalf("after three published: %q", got)
	}
}
