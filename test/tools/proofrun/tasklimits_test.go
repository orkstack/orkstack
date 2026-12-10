package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeHost writes files under a temporary root shaped like / on a Linux
// host, so the readers see a /proc and a /sys/fs/cgroup of the test's own.
func fakeHost(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

const fakeLimits = `Limit                     Soft Limit           Hard Limit           Units
Max cpu time              unlimited            unlimited            seconds
Max processes             63727                63728                processes
Max open files            65536                65536                files
`

// TestTaskLimits_NamesEveryLimitThatCanRefuseAThread: a thread is refused
// (EAGAIN) by the user's process limit, by the pids limit of any cgroup above
// the process (a systemd unit's TasksMax is its cgroup's pids.max), or by the
// kernel's own ceilings; each is a row, and one that cannot be read says so
// rather than ending the record.
func TestTaskLimits_NamesEveryLimitThatCanRefuseAThread(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{
			name: "cgroup v2, every file present",
			files: map[string]string{
				"proc/42/limits":                                         fakeLimits,
				"proc/42/cgroup":                                         "0::/system.slice/runner.service\n",
				"proc/sys/kernel/threads-max":                            "126000\n",
				"proc/sys/kernel/pid_max":                                "4194304\n",
				"sys/fs/cgroup/system.slice/runner.service/pids.max":     "19660\n",
				"sys/fs/cgroup/system.slice/runner.service/pids.current": "812\n",
				"sys/fs/cgroup/system.slice/pids.max":                    "max\n",
				"sys/fs/cgroup/system.slice/pids.current":                "900\n",
			},
			want: []string{
				"max_user_processes\t63727 (hard 63728)",
				"kernel.threads-max\t126000",
				"kernel.pid_max\t4194304",
				"cgroup /system.slice/runner.service pids.max\t19660",
				"cgroup /system.slice/runner.service pids.current\t812",
				"cgroup /system.slice pids.max\tmax",
				"cgroup /system.slice pids.current\t900",
			},
		},
		{
			name: "cgroup v1, the pids hierarchy",
			files: map[string]string{
				"proc/42/limits":                      fakeLimits,
				"proc/42/cgroup":                      "12:memory:/job\n7:pids:/job\n1:name=systemd:/job\n",
				"proc/sys/kernel/threads-max":         "126000\n",
				"proc/sys/kernel/pid_max":             "32768\n",
				"sys/fs/cgroup/pids/job/pids.max":     "4096\n",
				"sys/fs/cgroup/pids/job/pids.current": "17\n",
			},
			want: []string{
				"max_user_processes\t63727 (hard 63728)",
				"kernel.threads-max\t126000",
				"kernel.pid_max\t32768",
				"cgroup /job pids.max\t4096",
				"cgroup /job pids.current\t17",
			},
		},
		{
			name: "a cgroup namespace of its own: the limit at its root",
			files: map[string]string{
				"proc/42/limits":              fakeLimits,
				"proc/42/cgroup":              "0::/\n",
				"proc/sys/kernel/threads-max": "126000\n",
				"proc/sys/kernel/pid_max":     "32768\n",
				"sys/fs/cgroup/pids.max":      "1024\n",
				"sys/fs/cgroup/pids.current":  "300\n",
			},
			want: []string{
				"max_user_processes\t63727 (hard 63728)",
				"kernel.threads-max\t126000",
				"kernel.pid_max\t32768",
				"cgroup / pids.max\t1024",
				"cgroup / pids.current\t300",
			},
		},
		{
			name: "a cgroup without pids files",
			files: map[string]string{
				"proc/42/limits":              fakeLimits,
				"proc/42/cgroup":              "0::/job\n",
				"proc/sys/kernel/threads-max": "126000\n",
				"proc/sys/kernel/pid_max":     "32768\n",
			},
			want: []string{
				"max_user_processes\t63727 (hard 63728)",
				"kernel.threads-max\t126000",
				"kernel.pid_max\t32768",
				"cgroup\tunreadable",
			},
		},
		{
			name:  "nothing readable",
			files: map[string]string{},
			want: []string{
				"max_user_processes\tunreadable",
				"kernel.threads-max\tunreadable",
				"kernel.pid_max\tunreadable",
				"cgroup\tunreadable",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := fakeHost(t, tt.files)
			var got []string
			for _, row := range taskLimits(root, 42) {
				got = append(got, row[0]+"\t"+row[1])
			}
			if strings.Join(got, "\n") != strings.Join(tt.want, "\n") {
				t.Errorf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tt.want, "\n"))
			}
		})
	}
}

// TestTaskSample_CountsTheHostsTheUsersAndTheCgroupsTasks: the host's tasks
// (every thread), the user's threads (what its process limit counts: every
// process whose real uid is the user's, containers' included), and the
// cgroup's pids.current.
func TestTaskSample_CountsTheHostsTheUsersAndTheCgroupsTasks(t *testing.T) {
	root := fakeHost(t, map[string]string{
		"proc/loadavg":                   "0.50 0.40 0.30 3/1500 999\n",
		"proc/42/cgroup":                 "0::/job\n",
		"proc/42/status":                 "Name:\tproofrun\nUid:\t1001\t1001\t1001\t1001\nThreads:\t9\n",
		"proc/7/status":                  "Name:\tdockerd\nUid:\t0\t0\t0\t0\nThreads:\t40\n",
		"proc/8/status":                  "Name:\tdocker\nUid:\t1001\t0\t0\t0\nThreads:\t11\n",
		"proc/9/status":                  "Name:\tgone\n", // exited while read: no Uid, not counted
		"proc/self/status":               "Name:\tproofrun\nUid:\t1001\t1001\t1001\t1001\nThreads:\t9\n",
		"sys/fs/cgroup/job/pids.current": "64\n",
	})
	got := taskSample(root, 42, 1001)
	want := taskCounts{host: 1500, user: 20, cgroup: 64}
	if got != want {
		t.Errorf("taskSample = %+v; want %+v", got, want)
	}

	if got := taskSample(fakeHost(t, nil), 42, 1001); got != (taskCounts{host: -1, user: -1, cgroup: -1}) {
		t.Errorf("taskSample of an empty host = %+v; want -1 for what cannot be read", got)
	}
}

// lineSignal is a writer that says on a channel when each sample's line has
// been written, so a test changes the host only between two samples.
type lineSignal struct {
	buf   bytes.Buffer
	wrote chan struct{}
}

func (w *lineSignal) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	w.wrote <- struct{}{}
	return n, err
}

// TestSampleTasks_WritesEverySampleAndThePeaks: one sample at once, stamped
// with the clock, and one at every tick, stamped with the tick, until the
// context ends; then each column's peak and when it was first seen, which is
// what says whether a refused thread met a limit.
func TestSampleTasks_WritesEverySampleAndThePeaks(t *testing.T) {
	root := fakeHost(t, map[string]string{
		"proc/loadavg":                   "0 0 0 1/100 1\n",
		"proc/42/cgroup":                 "0::/job\n",
		"proc/42/status":                 "Uid:\t1001\t1001\t1001\t1001\nThreads:\t5\n",
		"sys/fs/cgroup/job/pids.current": "10\n",
	})
	set := func(name, body string) {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	now := func() time.Time { return time.Unix(1000, 0) }
	ticks := make(chan time.Time)
	ctx, cancel := context.WithCancel(context.Background())
	samples := &lineSignal{wrote: make(chan struct{}, 1)}
	var saved []string // written by the sampler, read only after done
	done := make(chan struct{})
	go func() {
		defer close(done)
		sampleTasks(ctx, ticks, now, root, 42, 1001, samples, func(p string) { saved = append(saved, p) })
	}()

	<-samples.wrote // the header
	<-samples.wrote // the first sample, at once
	set("proc/loadavg", "0 0 0 1/300 1\n")
	ticks <- time.Unix(1005, 0)
	<-samples.wrote
	set("sys/fs/cgroup/job/pids.current", "50\n")
	set("proc/loadavg", "0 0 0 1/200 1\n")
	ticks <- time.Unix(1010, 0)
	<-samples.wrote
	set("sys/fs/cgroup/job/pids.current", "20\n")
	ticks <- time.Unix(1015, 0)
	<-samples.wrote
	cancel()
	<-done

	wantSamples := "unix_time\thost_tasks\tuser_threads\tcgroup_pids\n" +
		"1000\t100\t5\t10\n" +
		"1005\t300\t5\t10\n" +
		"1010\t200\t5\t50\n" +
		"1015\t200\t5\t20\n"
	if samples.buf.String() != wantSamples {
		t.Errorf("samples:\n%s\nwant:\n%s", samples.buf.String(), wantSamples)
	}
	wantPeaks := "column\tpeak\tunix_time\n" +
		"host_tasks\t300\t1005\n" +
		"user_threads\t5\t1000\n" +
		"cgroup_pids\t50\t1010\n"
	// Kept at the first sample, at each of the two rises, and at the end:
	// the third tick raised nothing.
	if len(saved) != 4 {
		t.Fatalf("peaks kept %d times; want 4 (the first sample, two rises, the end):\n%s", len(saved), strings.Join(saved, "--\n"))
	}
	if saved[2] != wantPeaks || saved[3] != wantPeaks {
		t.Errorf("peaks kept after the last rise and at the end:\n%s--\n%s\nwant:\n%s", saved[2], saved[3], wantPeaks)
	}
}

// TestTaskCommands_NeverFailAProof: an unreadable host and an unwritable file
// are reported on stderr, and the command still exits 0; only a wrong
// invocation exits 2.
func TestTaskCommands_NeverFailAProof(t *testing.T) {
	dir := t.TempDir()
	if code := runCommand([]string{"task-limits", "-out", filepath.Join(dir, "no", "such", "dir", "x.tsv"), "-when", "start"}); code != 0 {
		t.Errorf("task-limits into a missing directory exited %d; want 0", code)
	}
	out := filepath.Join(dir, "task-limits.tsv")
	for _, when := range []string{"start", "failure"} {
		if code := runCommand([]string{"task-limits", "-out", out, "-when", when}); code != 0 {
			t.Fatalf("task-limits -when %s exited %d; want 0", when, code)
		}
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if lines[0] != "when\tunix_time\tlimit\tvalue" || !strings.HasPrefix(lines[1], "start\t") || !strings.HasPrefix(lines[len(lines)-1], "failure\t") {
		t.Errorf("task-limits.tsv: want one header, then the start rows, then the failure rows appended:\n%s", raw)
	}
	if strings.Count(string(raw), "when\t") != 1 {
		t.Errorf("task-limits.tsv repeats its header:\n%s", raw)
	}
	for _, args := range [][]string{
		{"task-limits", "-when", "start"},
		{"task-limits", "-out", out, "-when", "later"},
		{"task-sample", "-out", out},
		{"task-sample", "-out", out, "-peak", out, "-interval", "0s"},
	} {
		if code := runCommand(args); code != 2 {
			t.Errorf("%v exited %d; want 2", args, code)
		}
	}
}
