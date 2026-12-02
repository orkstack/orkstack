package main

import "github.com/orkstack/orkstack/internal/testsupport/tzdb"

// Every zone this package's tests load by name, and the engines and Orkers
// they start, read one pinned database, never the host's: a zone's
// transitions are then the same on every machine (internal/testsupport/tzdb).
func init() { tzdb.Pin() }
