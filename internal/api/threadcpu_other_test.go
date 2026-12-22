//go:build !linux

package api

import "time"

// threadCPU has no portable implementation here: the cost test falls back to
// the wall clock, which a loaded host can move (threadcpu_linux_test.go).
func threadCPU() (time.Duration, bool) { return 0, false }
