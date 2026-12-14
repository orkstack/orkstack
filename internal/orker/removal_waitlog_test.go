package orker_test

import (
	"strings"
	"testing"
)

// logsOrkersWaitCall reports whether a dockerd --debug log (docker:29) holds
// the wait call `docker wait` makes for container full: a "handling POST
// request" line whose request-url field ends in /containers/<full>/wait. The
// wait `docker start --attach` makes before the container starts asks for
// ?condition=next-exit, so logrus quotes its URL and its field ends in the
// query, never in /wait: the two are told apart by the log alone. The format
// is the pinned image's (dindImage); one that no longer matches fails the
// test at its deadline with the lines the daemon did log.
func logsOrkersWaitCall(log, full string) bool {
	want := "/containers/" + full + "/wait"
	for _, line := range strings.Split(log, "\n") {
		if !strings.Contains(line, `msg="handling POST request"`) {
			continue
		}
		for _, field := range strings.Fields(line) {
			if value, ok := strings.CutPrefix(field, "request-url="); ok && strings.HasSuffix(value, want) {
				return true
			}
		}
	}
	return false
}

// TestLogsOrkersWaitCall_ToldFromTheAttachsWait holds the matcher to lines a
// real docker:29-dind --debug logged for one container: the wait that
// `docker start --attach` sent, then the one `docker wait` sent.
func TestLogsOrkersWaitCall_ToldFromTheAttachsWait(t *testing.T) {
	const id = "55b54a07104209314db2dbd08c540346167fa0af7126c993e74d8d2493db0943"
	const other = "66b54a07104209314db2dbd08c540346167fa0af7126c993e74d8d2493db0943"
	attach := `time="2026-12-14T00:47:07.572177083Z" level=debug msg="handling POST request" method=POST module=api request-url="/v1.56/containers/` + id + `/wait?condition=next-exit" vars="map[name:` + id + ` version:1.56]"`
	orkers := `time="2026-12-14T00:47:08.571834731Z" level=debug msg="handling POST request" method=POST module=api request-url=/v1.56/containers/` + id + `/wait vars="map[name:` + id + ` version:1.56]"`
	// Not a request being handled: the daemon's account of one it answered
	// with an error, which carries the same request-url field.
	answered := strings.Replace(orkers, `msg="handling POST request"`, `msg="error response for POST request"`, 1)
	route := `time="2026-12-14T00:46:00Z" level=debug msg="Registering route" method=POST path="/containers/{name:.*}/wait"`
	for _, tt := range []struct {
		name, log, id string
		want          bool
	}{
		{"the attach's wait alone", attach, id, false},
		{"the Orker's wait", attach + "\n" + orkers, id, true},
		{"another container's wait", attach + "\n" + orkers, other, false},
		{"a line that is not a request being handled", attach + "\n" + answered, id, false},
		{"the route's registration", route, id, false},
		{"an empty log", "", id, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := logsOrkersWaitCall(tt.log, tt.id); got != tt.want {
				t.Errorf("logsOrkersWaitCall = %t, want %t", got, tt.want)
			}
		})
	}
}
