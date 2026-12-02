//go:build unix

package authn

import (
	"os"
	"syscall"
)

// openNonBlocking opens path for reading without blocking on a FIFO with no
// writer, and never takes a terminal as its controlling one, so its type can
// be checked on the handle before anything is read.
func openNonBlocking(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
}
