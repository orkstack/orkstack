package schedules

import "github.com/orkstack/orkstack/internal/testsupport/tzdb"

// The zones these tests name are looked up in one pinned database, never the
// host's (internal/testsupport/tzdb).
func init() { tzdb.Pin() }
