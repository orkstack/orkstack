//go:build !unix

package authn

import "os"

// openNonBlocking is os.Open where there are no FIFOs to block on.
func openNonBlocking(path string) (*os.File, error) { return os.Open(path) }
