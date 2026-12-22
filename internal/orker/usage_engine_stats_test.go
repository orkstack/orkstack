package orker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// statsResponse is a minimal HTTP/1.1 answer a fake dial-stdio CLI writes.
func statsResponse(status, body string) string {
	return "HTTP/1.1 " + status + "\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n" + body
}

// writeDockerFake writes a stand-in docker CLI whose script body runs under
// /bin/sh.
func writeDockerFake(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "docker")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// writeDialFake writes a fake docker CLI that answers `system dial-stdio`
// with path-keyed responses and records each request's path and whether it
// carried Accept: application/json in logPath ("<path> <yes|no>" lines).
func writeDialFake(t *testing.T, logPath string, responses map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	if logPath == "" {
		logPath = filepath.Join(dir, "requests.log")
	}
	var cases strings.Builder
	i := 0
	for path, response := range responses {
		rf := filepath.Join(dir, fmt.Sprintf("response-%d", i))
		i++
		if err := os.WriteFile(rf, []byte(response), 0o644); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&cases, "    %s) cat %s ;;\n", shellQuote(path), shellQuote(rf))
	}
	body := `if [ "$1" = system ] && [ "$2" = dial-stdio ]; then
  path=; accept=no
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
    case "$line" in
      GET\ *|POST\ *) path=$(printf '%s' "$line" | awk '{print $2}') ;;
      Accept:*application/json*) accept=yes ;;
    esac
  done
  printf '%s %s\n' "$path" "$accept" >> ` + shellQuote(logPath) + `
  case "$path" in
` + cases.String() + `    *) printf 'HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n' ;;
  esac
  exit 0
fi
exit 1
`
	return writeDockerFake(t, body)
}

// statsJSON renders a one-shot stats answer with the fields the reader uses
// plus the unknown fields a real Docker engine sends, which must be ignored.
func statsJSON(id, read string, totalUsage, usage, limit int64, maxUsage string) string {
	max := ""
	if maxUsage != "" {
		max = `"max_usage":` + maxUsage + `,`
	}
	return fmt.Sprintf(`{"id":%q,"read":%q,"preread":%q,"name":"/probe","os_type":"linux",`+
		`"pids_stats":{"current":1},"blkio_stats":{"io_service_bytes_recursive":[]},`+
		`"precpu_stats":{"cpu_usage":{"total_usage":1}},`+
		`"cpu_stats":{"cpu_usage":{"total_usage":%d,"usage_in_kernelmode":7},"online_cpus":2,"throttling_data":{}},`+
		`"memory_stats":{"usage":%d,"limit":%d,%s"stats":{"anon":61440,"pgfault":1123}},`+
		`"networks":{"eth0":{"rx_bytes":0}}}`,
		id, read, read, totalUsage, usage, limit, max)
}

// TestEngineStats_Decode: the engine's one-shot stats answer is decoded
// strictly: required fields are present and non-negative, the id must equal
// the container's full id, a zero read time is a gone container, max_usage
// when present is the peak read, a limit at or above MemTotal is no limit,
// and unknown members of the engine's answer are ignored.
func TestEngineStats_Decode(t *testing.T) {
	const read = "2026-12-20T10:00:00.123456789Z"
	id := usageID
	base := statsJSON(id, read, 337732000, 2834432, 33532080128, "")
	badID := strings.Repeat("a", 64)

	for _, tc := range []struct {
		name     string
		body     string
		id       string
		memTotal int64
		want     cgroupReading
		wantErr  error
	}{
		{
			name: "v2 with unknown fields",
			body: base, id: id, memTotal: 64 << 30,
			want: cgroupReading{cpuSeconds: 0.337732, memory: 2834432, memoryPeak: 2834432, limit: 33532080128},
		},
		{
			name: "v1 with max_usage",
			body: statsJSON(id, read, 2000000000, 4000000, 10000000, "5000000"),
			id:   id, memTotal: 64 << 30,
			want: cgroupReading{cpuSeconds: 2, memory: 4000000, memoryPeak: 5000000, peakRead: true, limit: 10000000},
		},
		{
			name: "stopped is zero read time",
			body: statsJSON(id, "0001-01-01T00:00:00Z", 1, 1, 1, ""),
			id:   id, wantErr: errCgroupGone,
		},
		{
			name: "id mismatch",
			body: statsJSON(badID, read, 1, 1, 1, ""),
			id:   id, wantErr: errCgroupRead,
		},
		{
			name: "bad id shape",
			body: statsJSON("bad", read, 1, 1, 1, ""),
			id:   "bad", wantErr: errCgroupRead,
		},
		{
			name: "negative cpu",
			body: statsJSON(id, read, -1, 1, 1, ""),
			id:   id, wantErr: errCgroupRead,
		},
		{
			name: "negative memory usage",
			body: statsJSON(id, read, 1, -1, 1, ""),
			id:   id, wantErr: errCgroupRead,
		},
		{
			name: "negative memory limit",
			body: statsJSON(id, read, 1, 1, -1, ""),
			id:   id, wantErr: errCgroupRead,
		},
		{
			name: "negative max_usage",
			body: statsJSON(id, read, 1, 1, 1, "-2"),
			id:   id, wantErr: errCgroupRead,
		},
		{name: "missing id", body: `{"read":"` + read + `","cpu_stats":{"cpu_usage":{"total_usage":1}},"memory_stats":{"usage":1,"limit":1}}`, id: id, wantErr: errCgroupRead},
		{name: "missing read", body: `{"id":"` + id + `","cpu_stats":{"cpu_usage":{"total_usage":1}},"memory_stats":{"usage":1,"limit":1}}`, id: id, wantErr: errCgroupRead},
		{name: "malformed read time", body: statsJSON(id, "yesterday", 1, 1, 1, ""), id: id, wantErr: errCgroupRead},
		{name: "missing cpu total_usage", body: `{"id":"` + id + `","read":"` + read + `","cpu_stats":{"cpu_usage":{}},"memory_stats":{"usage":1,"limit":1}}`, id: id, wantErr: errCgroupRead},
		{name: "missing memory usage", body: `{"id":"` + id + `","read":"` + read + `","cpu_stats":{"cpu_usage":{"total_usage":1}},"memory_stats":{"limit":1}}`, id: id, wantErr: errCgroupRead},
		{name: "missing memory limit", body: `{"id":"` + id + `","read":"` + read + `","cpu_stats":{"cpu_usage":{"total_usage":1}},"memory_stats":{"usage":1}}`, id: id, wantErr: errCgroupRead},
		{name: "wrong type", body: `{"id":"` + id + `","read":"` + read + `","cpu_stats":{"cpu_usage":{"total_usage":"1"}},"memory_stats":{"usage":1,"limit":1}}`, id: id, wantErr: errCgroupRead},
		{name: "truncated", body: base[:len(base)/2], id: id, wantErr: errCgroupRead},
		{name: "not an object", body: `[]`, id: id, wantErr: errCgroupRead},
		{
			name: "limit at MemTotal is no limit",
			body: statsJSON(id, read, 1, 1, 1000, ""),
			id:   id, memTotal: 1000,
			want: cgroupReading{cpuSeconds: 1e-9, memory: 1, memoryPeak: 1, limit: 0},
		},
		{
			name: "limit above MemTotal is no limit",
			body: statsJSON(id, read, 1, 1, 1001, ""),
			id:   id, memTotal: 1000,
			want: cgroupReading{cpuSeconds: 1e-9, memory: 1, memoryPeak: 1, limit: 0},
		},
		{
			name: "limit below MemTotal is kept",
			body: statsJSON(id, read, 1, 1, 999, ""),
			id:   id, memTotal: 1000,
			want: cgroupReading{cpuSeconds: 1e-9, memory: 1, memoryPeak: 1, limit: 999},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decodeEngineStats([]byte(tc.body), tc.id, tc.memTotal)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("decode = %+v, %v; want error %v", got, err, tc.wantErr)
				}
				if got != (cgroupReading{}) {
					t.Fatalf("failed decode returned %+v, want zero reading", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("decode = %+v, %v; want %+v", got, err, tc.want)
			}
			if math.Abs(got.cpuSeconds-tc.want.cpuSeconds) > 1e-12 ||
				got.memory != tc.want.memory || got.memoryPeak != tc.want.memoryPeak ||
				got.peakRead != tc.want.peakRead || got.limit != tc.want.limit || got.oomKills != 0 {
				t.Fatalf("decode = %+v; want %+v", got, tc.want)
			}
		})
	}
}

// FuzzEngineStats: arbitrary bytes never panic the stats decoder; a failed
// decode yields the zero reading, and a successful one obeys the reader's
// stated invariants.
func FuzzEngineStats(f *testing.F) {
	valid := statsJSON(usageID, "2026-12-20T10:00:00Z", 337732000, 2834432, 33532080128, "")
	for _, seed := range []string{
		valid,
		statsJSON(usageID, "2026-12-20T10:00:00Z", 1, 1, 1, "2"),
		statsJSON(usageID, "0001-01-01T00:00:00Z", 1, 1, 1, ""),
		statsJSON(usageID, "2026-12-20T10:00:00Z", -1, 1, 1, ""),
		statsJSON(usageID, "2026-12-20T10:00:00Z", 1, 1, 1, ""),
		`null`, `{}`, `[]`, `{"id":"` + usageID, `{"id":"` + usageID + `","read":"x"}`, "",
	} {
		f.Add(seed, int64(0))
		f.Add(seed, int64(64<<30))
	}
	f.Fuzz(func(t *testing.T, body string, memTotal int64) {
		got, err := decodeEngineStats([]byte(body), usageID, memTotal)
		if err != nil {
			if got != (cgroupReading{}) {
				t.Fatalf("decode error %v returned non-zero reading %+v", err, got)
			}
			return
		}
		if got.cpuSeconds < 0 || math.IsNaN(got.cpuSeconds) || math.IsInf(got.cpuSeconds, 0) ||
			got.memory < 0 || got.memoryPeak < 0 || got.limit < 0 || got.oomKills != 0 {
			t.Fatalf("decode returned invalid reading %+v", got)
		}
		if !got.peakRead && got.memoryPeak != got.memory {
			t.Fatalf("without max_usage peak %d != memory %d", got.memoryPeak, got.memory)
		}
		if memTotal > 0 && got.limit >= memTotal {
			t.Fatalf("limit %d was kept at or above MemTotal %d", got.limit, memTotal)
		}
	})
}

// TestEngineStats_Request: the HTTP client over dial-stdio sends Accept:
// application/json, requests the one-shot stats path, refuses redirects,
// caps the answer at 64 KiB, never joins a malformed id into the path, and
// treats 404 as gone while another status is a read error.
func TestEngineStats_Request(t *testing.T) {
	ctx := context.Background()
	statsPath := "/containers/" + usageID + "/stats?stream=false&one-shot=true"
	valid := statsResponse("200 OK", statsJSON(usageID, "2026-12-20T10:00:00Z", 500000000, 1024, 2048, "2048"))

	t.Run("accept header and path", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "requests.log")
		bin := writeDialFake(t, logPath, map[string]string{statsPath: valid})
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		runtime.setEngineStatsProof(true, 64<<30, false)
		got, err := runtime.engineStats(ctx, ContainerID(usageID))
		if err != nil {
			t.Fatalf("engineStats = %v", err)
		}
		if got.cpuSeconds != 0.5 || got.memory != 1024 || got.memoryPeak != 2048 || !got.peakRead || got.limit != 2048 {
			t.Fatalf("reading = %+v", got)
		}
		raw, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		want := statsPath + " yes\n"
		if string(raw) != want {
			t.Fatalf("request log = %q, want %q", raw, want)
		}
	})

	t.Run("redirect refused", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "requests.log")
		bin := writeDialFake(t, logPath, map[string]string{
			statsPath: "HTTP/1.1 302 Found\r\nLocation: /elsewhere\r\nConnection: close\r\n\r\n",
		})
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		_, status, err := runtime.engineStatsRequest(ctx, statsPath, engineStatsMaxBody)
		if !errors.Is(err, errEngineStatsRedirect) {
			t.Fatalf("redirect error = %v (status %d), want errEngineStatsRedirect", err, status)
		}
		raw, _ := os.ReadFile(logPath)
		if lines := strings.Count(string(raw), "\n"); lines != 1 {
			t.Fatalf("redirect followed: %d requests (%q)", lines, raw)
		}
	})

	t.Run("oversize body refused", func(t *testing.T) {
		big := strings.Repeat("a", engineStatsMaxBody)
		bin := writeDialFake(t, "", map[string]string{statsPath: statsResponse("200 OK", big+big)})
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		body, status, err := runtime.engineStatsRequest(ctx, statsPath, engineStatsMaxBody)
		if err == nil || body != nil || status != 200 {
			t.Fatalf("oversize = body %d bytes, status %d, err %v; want error, nil body, status 200", len(body), status, err)
		}
		if !strings.Contains(err.Error(), "larger than") {
			t.Fatalf("oversize error = %v, want it to name the bound", err)
		}
	})

	t.Run("bad id never reaches the engine", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "invoked")
		bin := writeDockerFake(t, "touch "+shellQuote(marker)+"\nexit 1\n")
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		runtime.setEngineStatsProof(true, 64<<30, false)
		if _, err := runtime.engineStats(ctx, ContainerID("../../info")); !errors.Is(err, errCgroupRead) {
			t.Fatalf("bad id error = %v, want errCgroupRead", err)
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("a malformed container id started the CLI")
		}
	})

	t.Run("404 is gone", func(t *testing.T) {
		bin := writeDialFake(t, "", map[string]string{statsPath: statsResponse("404 Not Found", "no such container")})
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		runtime.setEngineStatsProof(true, 64<<30, false)
		if _, err := runtime.engineStats(ctx, ContainerID(usageID)); !errors.Is(err, errCgroupGone) {
			t.Fatalf("404 = %v, want errCgroupGone", err)
		}
	})

	t.Run("other status is a read error", func(t *testing.T) {
		bin := writeDialFake(t, "", map[string]string{statsPath: statsResponse("500 Internal Server Error", "boom")})
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		runtime.setEngineStatsProof(true, 64<<30, false)
		if _, err := runtime.engineStats(ctx, ContainerID(usageID)); !errors.Is(err, errCgroupRead) {
			t.Fatalf("500 = %v, want errCgroupRead", err)
		}
	})

	t.Run("unproven route tries nothing", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "invoked")
		bin := writeDockerFake(t, "touch "+shellQuote(marker)+"\nexit 1\n")
		runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect}
		if _, err := runtime.engineStats(ctx, ContainerID(usageID)); !errors.Is(err, errEngineStatsUnavailable) {
			t.Fatalf("unproven engineStats = %v, want errEngineStatsUnavailable", err)
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("an unproven engine route started the CLI")
		}
	})
}

// TestEngineStats_OneReadOutstanding: a sample arriving while the previous
// engine read for the same container is still running is skipped, not
// queued; once the read ends a later sample reads again.
func TestEngineStats_OneReadOutstanding(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	release := filepath.Join(dir, "release")
	response := statsResponse("200 OK", statsJSON(usageID, "2026-12-20T10:00:00Z", 500000000, 1024, 2048, ""))
	respFile := filepath.Join(dir, "response")
	if err := os.WriteFile(respFile, []byte(response), 0o644); err != nil {
		t.Fatal(err)
	}
	body := `if [ "$1" = system ] && [ "$2" = dial-stdio ]; then
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
  done
  touch ` + shellQuote(started) + `
  while [ ! -e ` + shellQuote(release) + ` ]; do sleep 0.01; done
  cat ` + shellQuote(respFile) + `
  exit 0
fi
exit 1
`
	bin := writeDockerFake(t, body)
	runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect, statsReadTimeout: 5 * time.Second}
	runtime.setEngineStatsProof(true, 64<<30, false)

	type result struct {
		r   cgroupReading
		err error
	}
	first := make(chan result, 1)
	go func() {
		r, err := runtime.engineStats(context.Background(), ContainerID(usageID))
		first <- result{r, err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the first read never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := runtime.engineStats(context.Background(), ContainerID(usageID)); !errors.Is(err, errEngineStatsSkipped) {
		t.Fatalf("a sample during an outstanding read = %v, want errEngineStatsSkipped", err)
	}
	if err := os.WriteFile(release, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-first:
		if got.err != nil || got.r.cpuSeconds != 0.5 || got.r.memory != 1024 {
			t.Fatalf("first read = %+v, %v", got.r, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first read never returned")
	}
	if r, err := runtime.engineStats(context.Background(), ContainerID(usageID)); err != nil || r.memory != 1024 {
		t.Fatalf("a read after the first ended = %+v, %v", r, err)
	}
}

// TestDialStdioConn_ClosesTheCLI: a hung dial-stdio CLI is killed and reaped
// when its read's 2 s bound ends, leaving no process behind.
func TestDialStdioConn_ClosesTheCLI(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "pid")
	bin := writeDockerFake(t, `if [ "$1" = system ] && [ "$2" = dial-stdio ]; then
  echo $$ > `+shellQuote(pidfile)+`
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
  done
  printf 'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{"id":"'
  exec sleep 60
fi
exit 1
`)
	runtime := &DockerRuntime{Bin: bin, spoken: &dockerDialect, statsReadTimeout: 300 * time.Millisecond}
	runtime.setEngineStatsProof(true, 64<<30, false)
	started := time.Now()
	_, err := runtime.engineStatsReader(ContainerID(usageID))(false)
	if err == nil {
		t.Fatal("a hung engine answer decoded as a reading")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the bounded read took %v", elapsed)
	}
	raw, err := os.ReadFile(pidfile)
	if err != nil {
		t.Fatalf("the CLI recorded no pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatalf("pid %q: %v", raw, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("the hung dial-stdio CLI %d outlived its read", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestUsageLocator_Selection: orker.usage_source picks the route per
// attempt: cgroup stays cgroup-only; auto falls back to engine stats only
// when the cgroup is not visible, the container is still running and the boot
// proof passed; engine skips the cgroup locate; without the proof auto keeps
// CGROUP_NOT_VISIBLE; an ended container stays gone.
func TestUsageLocator_Selection(t *testing.T) {
	leaf := "system.slice/docker-" + usageID + ".scope"
	other := "system.slice/docker-" + strings.Repeat("b", 64) + ".scope"
	stats404 := `if [ "$1" = system ] && [ "$2" = dial-stdio ]; then
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
  done
  printf 'HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n'
  exit 0
fi
exit 1
`
	for _, tc := range []struct {
		name        string
		source      UsageSource
		proof       bool
		state       string // visible, notVisible, ended
		wantMethod  usageMethod
		wantErr     error
		wantReadErr error
	}{
		{"cgroup visible", UsageSourceCgroup, false, "visible", usageCgroupV2, nil, nil},
		{"cgroup not visible", UsageSourceCgroup, true, "notVisible", usageUnmeasured, errCgroupNotFound, nil},
		{"cgroup ended", UsageSourceCgroup, true, "ended", usageUnmeasured, errCgroupGone, nil},
		{"auto visible", UsageSourceAuto, true, "visible", usageCgroupV2, nil, nil},
		{"auto not visible, proof ok", UsageSourceAuto, true, "notVisible", usageEngineStats, nil, nil},
		{"auto not visible, proof failed", UsageSourceAuto, false, "notVisible", usageUnmeasured, errCgroupNotFound, nil},
		{"auto ended, proof ok", UsageSourceAuto, true, "ended", usageUnmeasured, errCgroupGone, nil},
		{"auto ended, proof failed", UsageSourceAuto, false, "ended", usageUnmeasured, errCgroupGone, nil},
		{"engine proof ok", UsageSourceEngine, true, "notVisible", usageEngineStats, nil, nil},
		{"engine proof failed", UsageSourceEngine, false, "notVisible", usageUnmeasured, errEngineStatsUnavailable, nil},
		{"engine ended reads gone from the engine", UsageSourceEngine, true, "ended", usageEngineStats, nil, errCgroupGone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var host cgroupHost
			var inspect string
			switch tc.state {
			case "visible":
				host = fakeHost(t, "0::/"+leaf+"\n", true, map[string]map[string]string{leaf: v2Files})
				inspect = "41"
			case "notVisible":
				host = fakeHost(t, "0::/"+other+"\n", true, map[string]map[string]string{other: v2Files})
				inspect = "41"
			case "ended":
				host = fakeHost(t, "", true, nil)
				inspect = "0"
			}
			var bin string
			if tc.source == UsageSourceEngine {
				bin = writeDockerFake(t, stats404)
			} else {
				bin = writeDockerFake(t, `if [ "$1" = inspect ]; then echo `+inspect+`; exit 0; fi
exit 1
`)
			}
			spoken := dockerDialect
			runtime := &DockerRuntime{Bin: bin, spoken: &spoken}
			if tc.proof {
				runtime.setEngineStatsProof(true, 64<<30, false)
			}
			read, method, err := runtime.usageLocator(ContainerID(usageID), host, tc.source)(context.Background())
			if !errors.Is(err, tc.wantErr) && !(tc.wantErr == nil && err == nil) {
				t.Fatalf("locate = (%v, %v); want error %v", method, err, tc.wantErr)
			}
			if tc.wantErr == nil && method != tc.wantMethod {
				t.Fatalf("method = %v, want %v", method, tc.wantMethod)
			}
			if err != nil {
				return
			}
			if read == nil {
				t.Fatal("locate returned no reader")
			}
			if tc.source == UsageSourceEngine && tc.state == "ended" {
				if _, err := read(false); !errors.Is(err, tc.wantReadErr) {
					t.Fatalf("engine read of an ended container = %v, want %v", err, tc.wantReadErr)
				}
				return
			}
			if method == usageCgroupV2 {
				r, err := read(false)
				if err != nil || r.cpuSeconds != 1 || r.memory != 5 {
					t.Fatalf("cgroup read = %+v, %v", r, err)
				}
			}
		})
	}
}

// TestParseUsageSource: unset is auto; auto, cgroup and engine are accepted
// (case and surrounding space ignored); anything else is refused naming the
// setting.
func TestParseUsageSource(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    UsageSource
		refused bool
	}{
		{"", DefaultUsageSource, false},
		{"auto", UsageSourceAuto, false},
		{"cgroup", UsageSourceCgroup, false},
		{"engine", UsageSourceEngine, false},
		{" ENGINE ", UsageSourceEngine, false},
		{"Cgroup", UsageSourceCgroup, false},
		{"file", "", true},
		{"none", "", true},
		{"engine stats", "", true},
	} {
		got, err := ParseUsageSource(tc.raw)
		if tc.refused {
			if err == nil || !strings.Contains(err.Error(), UsageSourceVar) {
				t.Errorf("ParseUsageSource(%q) = %q, %v; want refusal naming %s", tc.raw, got, err, UsageSourceVar)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("ParseUsageSource(%q) = %q, %v; want %q", tc.raw, got, err, tc.want)
		}
	}
	if DefaultUsageSource != UsageSourceAuto || !DefaultUsageSource.auto() || !UsageSource("").auto() ||
		UsageSourceCgroup.auto() || UsageSourceEngine.auto() {
		t.Fatal("default usage source is not auto")
	}
}

// FuzzParseUsageSource: whatever it accepts is exactly one of auto, cgroup or
// engine; whatever it refuses names the setting.
func FuzzParseUsageSource(f *testing.F) {
	for _, seed := range []string{"", "auto", "cgroup", "engine", "ENGINE", " cgroup ", "file", "0", "a\x00b"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, err := ParseUsageSource(raw)
		if err != nil {
			if got != "" || !strings.Contains(err.Error(), UsageSourceVar) {
				t.Fatalf("ParseUsageSource(%q) = %q, %v", raw, got, err)
			}
			return
		}
		if got != UsageSourceAuto && got != UsageSourceCgroup && got != UsageSourceEngine {
			t.Fatalf("ParseUsageSource(%q) accepted %q", raw, got)
		}
	})
}

// fakeUsageProver is a ContainerRuntime with a scripted boot proof.
type fakeUsageProver struct {
	*phaseCapturingRuntime
	calls     int
	permanent bool
	err       error
}

func (f *fakeUsageProver) proveUsageEngine(context.Context) (bool, error) {
	f.calls++
	return f.permanent, f.err
}

// TestBootUsageEngine: cgroup and measuring-off read no proof; an explicit
// engine refuses boot on a failed proof or a runtime that cannot prove it;
// auto only warns and keeps cgroup faults visible; success logs availability.
func TestBootUsageEngine(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name      string
		source    UsageSource
		interval  time.Duration
		runtime   ContainerRuntime
		wantErr   bool
		wantCalls int
		wantLog   []string
	}{
		{
			name: "cgroup reads no proof", source: UsageSourceCgroup, interval: time.Second,
			runtime: &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, err: errors.New("unused")},
		},
		{
			name: "measuring off reads no proof", source: UsageSourceAuto, interval: 0,
			runtime: &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, err: errors.New("unused")},
		},
		{
			name: "measuring off with engine warns", source: UsageSourceEngine, interval: 0,
			runtime: &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, err: errors.New("unused")},
			wantLog: []string{"WARN", UsageSourceVar},
		},
		{
			name: "auto without a prover", source: UsageSourceAuto, interval: time.Second,
			runtime: &phaseCapturingRuntime{},
		},
		{
			name: "engine without a prover refuses", source: UsageSourceEngine, interval: time.Second,
			runtime: &phaseCapturingRuntime{}, wantErr: true, wantLog: nil,
		},
		{
			name: "engine with a failed proof refuses", source: UsageSourceEngine, interval: time.Second,
			runtime: &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, err: errors.New("dead endpoint")},
			wantErr: true, wantCalls: 1,
		},
		{
			name: "auto with a permanent failure says cgroups only", source: UsageSourceAuto, interval: time.Second,
			runtime:   &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, permanent: true, err: errors.New("podman")},
			wantCalls: 1, wantLog: []string{"engine stats unavailable; measuring reads cgroups only", "podman"},
		},
		{
			name: "auto with a transient failure says it will retry", source: UsageSourceAuto, interval: time.Second,
			runtime:   &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}, err: errors.New("slow")},
			wantCalls: 1, wantLog: []string{"WARN", "will retry", "slow"},
		},
		{
			name: "success says available", source: UsageSourceEngine, interval: time.Second,
			runtime:   &fakeUsageProver{phaseCapturingRuntime: &phaseCapturingRuntime{}},
			wantCalls: 1, wantLog: []string{"INFO", "engine stats available"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			logger := slog.New(slog.NewTextHandler(&out, nil))
			err := bootUsageEngine(ctx, logger, tc.interval, tc.source, tc.runtime)
			if (err != nil) != tc.wantErr {
				t.Fatalf("bootUsageEngine = %v, wantErr %v", err, tc.wantErr)
			}
			if prover, ok := tc.runtime.(*fakeUsageProver); ok && prover.calls != tc.wantCalls {
				t.Fatalf("prove called %d times, want %d", prover.calls, tc.wantCalls)
			}
			logged := out.String()
			at := 0
			for _, want := range tc.wantLog {
				i := strings.Index(logged[at:], want)
				if i < 0 {
					t.Fatalf("logged %q; want %q after %d", logged, want, at)
				}
				at += i + len(want)
			}
		})
	}
}

// TestRetryUsageEngineProof_BackoffAndStop: a failed proof retries on the
// per-process backoff from 30 s doubling to 10 min, stops on success, a
// permanent refusal or context cancellation, and never counts a success.
func TestRetryUsageEngineProof_BackoffAndStop(t *testing.T) {
	t.Run("success after transient failures", func(t *testing.T) {
		prover := &sequenceProver{results: []proveResult{
			{err: errors.New("1")}, {err: errors.New("2")}, {err: errors.New("3")},
			{err: errors.New("4")}, {err: errors.New("5")}, {err: errors.New("6")},
			{},
		}}
		var waits []time.Duration
		var out strings.Builder
		retryUsageEngineProof(context.Background(), prover, slog.New(slog.NewTextHandler(&out, nil)), func(d time.Duration) <-chan time.Time {
			waits = append(waits, d)
			ch := make(chan time.Time)
			close(ch)
			return ch
		})
		want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 10 * time.Minute, 10 * time.Minute}
		if fmt.Sprint(waits) != fmt.Sprint(want) {
			t.Fatalf("waits = %v, want %v", waits, want)
		}
		if prover.calls != 7 {
			t.Fatalf("prove called %d times, want 7", prover.calls)
		}
		if !strings.Contains(out.String(), "engine stats available after retrying") {
			t.Fatalf("log = %q, want the recovered line", out.String())
		}
	})
	t.Run("permanent failure stops", func(t *testing.T) {
		prover := &sequenceProver{results: []proveResult{{permanent: true, err: errors.New("podman")}}}
		var out strings.Builder
		retryUsageEngineProof(context.Background(), prover, slog.New(slog.NewTextHandler(&out, nil)), func(time.Duration) <-chan time.Time {
			ch := make(chan time.Time)
			close(ch)
			return ch
		})
		if prover.calls != 1 {
			t.Fatalf("prove called %d times, want 1", prover.calls)
		}
		if !strings.Contains(out.String(), "engine stats unavailable; measuring reads cgroups only") {
			t.Fatalf("log = %q, want the cgroups-only line", out.String())
		}
	})
	t.Run("context ends the retries", func(t *testing.T) {
		prover := &sequenceProver{results: []proveResult{{err: errors.New("never fixed")}}}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		retryUsageEngineProof(ctx, prover, slog.New(slog.NewTextHandler(&strings.Builder{}, nil)), func(time.Duration) <-chan time.Time {
			return nil
		})
		if prover.calls != 0 {
			t.Fatalf("prove called %d times after cancellation, want 0", prover.calls)
		}
	})
}

type proveResult struct {
	permanent bool
	err       error
}

type sequenceProver struct {
	results []proveResult
	calls   int
}

func (p *sequenceProver) proveUsageEngine(context.Context) (bool, error) {
	i := p.calls
	p.calls++
	if i >= len(p.results) {
		return false, nil
	}
	return p.results[i].permanent, p.results[i].err
}

// TestProveUsageEngine: the boot proof refuses Podman's CLI or engine
// permanently, and on Docker asks /_ping then /info with Accept:
// application/json, reading MemTotal from /info while ignoring its unknown
// fields.
func TestProveUsageEngine(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		d    dialect
	}{
		{"podman CLI", dialect{cli: CLIPodman, engine: CLIPodman}},
		{"docker CLI on podman engine", dialect{cli: CLIDocker, engine: CLIPodman}},
		{"podman CLI on docker engine", dialect{cli: CLIPodman, engine: CLIDocker}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := &DockerRuntime{spoken: &tc.d}
			permanent, err := runtime.proveUsageEngine(ctx)
			if !permanent || err == nil || !strings.Contains(err.Error(), "Docker CLI and the Docker engine") {
				t.Fatalf("prove = permanent %v, %v; want a permanent refusal naming the dialect", permanent, err)
			}
			if ok, _ := runtime.engineStatsProofState(); ok || !runtime.engineProof.permanent {
				t.Fatalf("proof state = %+v, want failed and permanent", runtime.engineProof)
			}
		})
	}

	t.Run("docker proves and reads MemTotal", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "requests.log")
		info := `{"ID":"abc","MemTotal":68719476736,"Name":"host","ServerVersion":"29.10.1","Plugins":{"Volume":["local"]},"Warnings":null}`
		bin := writeDialFake(t, logPath, map[string]string{
			"/_ping": statsResponse("200 OK", "OK"),
			"/info":  statsResponse("200 OK", info),
		})
		spoken := dockerDialect
		runtime := &DockerRuntime{Bin: bin, spoken: &spoken}
		permanent, err := runtime.proveUsageEngine(ctx)
		if permanent || err != nil {
			t.Fatalf("prove = permanent %v, %v; want success", permanent, err)
		}
		if ok, mem := runtime.engineStatsProofState(); !ok || mem != 68719476736 {
			t.Fatalf("proof state = ok %v MemTotal %d", ok, mem)
		}
		raw, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(raw), "/_ping yes\n/info yes\n"; got != want {
			t.Fatalf("proof requests = %q, want %q", got, want)
		}
	})

	t.Run("info without MemTotal is not success", func(t *testing.T) {
		bin := writeDialFake(t, "", map[string]string{
			"/_ping": statsResponse("200 OK", "OK"),
			"/info":  statsResponse("200 OK", `{"ID":"abc","MemTotal":0}`),
		})
		spoken := dockerDialect
		runtime := &DockerRuntime{Bin: bin, spoken: &spoken}
		permanent, err := runtime.proveUsageEngine(ctx)
		if permanent || err == nil || !strings.Contains(err.Error(), "MemTotal") {
			t.Fatalf("prove with MemTotal 0 = permanent %v, %v; want a retryable error naming MemTotal", permanent, err)
		}
		if ok, _ := runtime.engineStatsProofState(); ok {
			t.Fatal("a failed proof marked the route available")
		}
	})

	t.Run("ping status is checked", func(t *testing.T) {
		bin := writeDialFake(t, "", map[string]string{
			"/_ping": statsResponse("503 Service Unavailable", "starting"),
		})
		spoken := dockerDialect
		runtime := &DockerRuntime{Bin: bin, spoken: &spoken}
		permanent, err := runtime.proveUsageEngine(ctx)
		if permanent || err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("prove with ping 503 = permanent %v, %v; want a retryable error naming 503", permanent, err)
		}
	})
}
