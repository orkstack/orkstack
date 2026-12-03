//go:build windows

package main

import (
	"errors"

	"golang.org/x/sys/windows"
)

// connectionBroken reports whether err is the peer closing or resetting a
// connection under the client's write or read: Windows says so with
// WSAECONNRESET and WSAECONNABORTED, never EPIPE.
func connectionBroken(err error) bool {
	return errors.Is(err, windows.WSAECONNRESET) || errors.Is(err, windows.WSAECONNABORTED)
}
