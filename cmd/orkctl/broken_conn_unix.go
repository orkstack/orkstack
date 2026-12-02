//go:build !windows

package main

import (
	"errors"
	"syscall"
)

// connectionBroken reports whether err is the peer closing or resetting a
// connection under the client's write or read.
func connectionBroken(err error) bool {
	return errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
}
