//go:build !unix

package authn

import "errors"

func mkfifo(string) error { return errors.New("no FIFO") }
