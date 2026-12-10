package main

// The task-limits and task-sample subcommands record what a CI part's host
// allows and uses in threads, so a refused thread (pthread_create: EAGAIN,
// "Resource temporarily unavailable") names the limit it met. They read /proc
// and /sys/fs/cgroup, write records into the part, and never fail a gate.
//
// Weighed and not taken: sysstat's pidstat (not on the runner image, and its
// -t view lists threads rather than totals), gopsutil (a module for a tool
// that is standard library only), and `systemctl show -p TasksMax` (a unit's
// TasksMax is its cgroup's pids.max, which the cgroup walk records with every
// cgroup above it).

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const taskSampleInterval = 5 * time.Second

// readTrim is a file's content without its surrounding space.
func readTrim(path string) (string, error) {
	raw, err := os.ReadFile(path)
	return strings.TrimSpace(string(raw)), err
}

// processCgroup is the path, relative to its hierarchy's mount, of the cgroup
// that holds the pids limit of process pid, and that hierarchy's mount under
// root: the unified one on cgroup v2, the pids controller's on v1.
func processCgroup(root string, pid int) (path, mount string, ok bool) {
	raw, err := os.ReadFile(filepath.Join(root, "proc", strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return "", "", false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[0] == "0" && parts[1] == "" {
			return parts[2], filepath.Join(root, "sys", "fs", "cgroup"), true
		}
		for _, c := range strings.Split(parts[1], ",") {
			if c == "pids" {
				return parts[2], filepath.Join(root, "sys", "fs", "cgroup", "pids"), true
			}
		}
	}
	return "", "", false
}

// taskLimits are the limits that can refuse process pid a thread, as rows of
// a name and a value: the user's process limit (RLIMIT_NPROC, which counts
// every thread of the user's real uid), the kernel's ceilings, and the pids
// limit and count of its cgroup and of every cgroup above it. A value that
// cannot be read is "unreadable"; a record is never cut short.
func taskLimits(root string, pid int) [][2]string {
	rows := [][2]string{{"max_user_processes", "unreadable"}}
	if raw, err := os.ReadFile(filepath.Join(root, "proc", strconv.Itoa(pid), "limits")); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			rest, ok := strings.CutPrefix(line, "Max processes")
			if f := strings.Fields(rest); ok && len(f) >= 2 {
				rows[0][1] = f[0] + " (hard " + f[1] + ")"
			}
		}
	}
	for _, k := range []string{"threads-max", "pid_max"} {
		v, err := readTrim(filepath.Join(root, "proc", "sys", "kernel", k))
		if err != nil {
			v = "unreadable"
		}
		rows = append(rows, [2]string{"kernel." + k, v})
	}
	path, mount, ok := processCgroup(root, pid)
	n := len(rows)
	// "/" too: in a cgroup namespace of its own, a process's cgroup is "/",
	// and the limit at that root is the one it meets. At the host's true
	// root the files do not exist and nothing is added.
	for p := filepath.Clean("/" + path); ok; p = filepath.Dir(p) {
		for _, f := range []string{"pids.max", "pids.current"} {
			if v, err := readTrim(filepath.Join(mount, p, f)); err == nil {
				rows = append(rows, [2]string{"cgroup " + p + " " + f, v})
			}
		}
		if p == "/" {
			break
		}
	}
	if len(rows) == n {
		rows = append(rows, [2]string{"cgroup", "unreadable"})
	}
	return rows
}

// taskCounts is one sample: the host's tasks (every thread), the threads of
// processes whose real uid is the user's in the sampler's pid namespace (on a
// runner, the host's), and the pids.current of the sampler's cgroup. -1 is a
// count that could not be read.
type taskCounts struct{ host, user, cgroup int }

// taskSample reads one taskCounts for the user uid and the cgroup of pid.
func taskSample(root string, pid, uid int) taskCounts {
	c := taskCounts{host: -1, cgroup: -1}
	// /proc/loadavg's fourth field is running/total, the host's tasks.
	if v, err := readTrim(filepath.Join(root, "proc", "loadavg")); err == nil {
		if f := strings.Fields(v); len(f) >= 4 {
			if _, total, ok := strings.Cut(f[3], "/"); ok {
				if n, err := strconv.Atoi(total); err == nil {
					c.host = n
				}
			}
		}
	}
	entries, err := os.ReadDir(filepath.Join(root, "proc"))
	if err != nil {
		c.user = -1
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		c.user += userThreads(filepath.Join(root, "proc", e.Name(), "status"), uid)
	}
	if path, mount, ok := processCgroup(root, pid); ok {
		if v, err := readTrim(filepath.Join(mount, path, "pids.current")); err == nil {
			if n, err := strconv.Atoi(v); err == nil {
				c.cgroup = n
			}
		}
	}
	return c
}

// userThreads is the Threads of a /proc/<pid>/status whose real uid is uid,
// else 0: a process that exited while it was read counts nothing.
func userThreads(status string, uid int) int {
	f, err := os.Open(status)
	if err != nil {
		return 0
	}
	defer f.Close()
	mine, threads := false, 0
	s := bufio.NewScanner(f)
	for s.Scan() {
		k, v, _ := strings.Cut(s.Text(), ":")
		fields := strings.Fields(v)
		switch {
		case k == "Uid" && len(fields) > 0:
			mine = fields[0] == strconv.Itoa(uid)
		case k == "Threads" && len(fields) > 0:
			threads, _ = strconv.Atoi(fields[0])
		}
	}
	if !mine {
		return 0
	}
	return threads
}

// sampleTasks writes a header and a sample at once, stamped by now, and one
// at every tick, stamped by the tick, to samples until ctx ends. Each
// column's peak and the time it was first seen go to savePeaks whenever a
// peak rises, so a sampler killed, or itself refused a thread, has already
// kept them, and once more when ctx ends.
func sampleTasks(ctx context.Context, ticks <-chan time.Time, now func() time.Time, root string, pid, uid int, samples io.Writer, savePeaks func(string)) {
	names := []string{"host_tasks", "user_threads", "cgroup_pids"}
	peak := [3]int{-1, -1, -1}
	var at [3]int64
	peaks := func() string {
		var b strings.Builder
		b.WriteString("column\tpeak\tunix_time\n")
		for i, n := range names {
			fmt.Fprintf(&b, "%s\t%d\t%d\n", n, peak[i], at[i])
		}
		return b.String()
	}
	write := func(t time.Time) {
		c := taskSample(root, pid, uid)
		rose := false
		for i, v := range []int{c.host, c.user, c.cgroup} {
			if v > peak[i] {
				peak[i], at[i], rose = v, t.Unix(), true
			}
		}
		fmt.Fprintf(samples, "%d\t%d\t%d\t%d\n", t.Unix(), c.host, c.user, c.cgroup)
		if rose {
			savePeaks(peaks())
		}
	}
	fmt.Fprintf(samples, "unix_time\t%s\n", strings.Join(names, "\t"))
	write(now())
	for {
		select {
		case <-ctx.Done():
			savePeaks(peaks())
			return
		case t := <-ticks:
			write(t)
		}
	}
}

// replaceFile writes body to path through a temporary file renamed over it,
// so a reader, or an upload, never sees half of it.
func replaceFile(path, body string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.WriteString(body); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// cmdTaskLimits appends this host's task limits to a TSV, under one header,
// each row stamped with when (start or failure).
func cmdTaskLimits(args []string) int {
	fs := flag.NewFlagSet("task-limits", flag.ContinueOnError)
	out := fs.String("out", "", "the TSV to append to (required)")
	when := fs.String("when", "", "start or failure (required)")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *out == "" || (*when != "start" && *when != "failure") {
		fmt.Fprintln(os.Stderr, "proofrun task-limits -out FILE -when start|failure")
		return 2
	}
	f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun task-limits:", err)
		return 0
	}
	if st, err := f.Stat(); err == nil && st.Size() == 0 {
		fmt.Fprintln(f, "when\tunix_time\tlimit\tvalue")
	}
	t := time.Now().Unix()
	for _, row := range taskLimits("/", os.Getpid()) {
		fmt.Fprintf(f, "%s\t%d\t%s\t%s\n", *when, t, row[0], row[1])
	}
	if err := f.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "proofrun task-limits:", err)
	}
	return 0
}

// cmdTaskSample samples this host's tasks every interval until SIGTERM,
// SIGINT or SIGHUP, keeping the peaks as they rise.
func cmdTaskSample(args []string) int {
	fs := flag.NewFlagSet("task-sample", flag.ContinueOnError)
	out := fs.String("out", "", "the samples' TSV (required)")
	peak := fs.String("peak", "", "the peaks' TSV, written when the sampler is stopped (required)")
	interval := fs.Duration("interval", taskSampleInterval, "how often to sample")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *out == "" || *peak == "" || *interval <= 0 {
		fmt.Fprintln(os.Stderr, "proofrun task-sample -out FILE -peak FILE [-interval D]")
		return 2
	}
	samples, err := os.Create(*out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun task-sample:", err)
		return 0
	}
	defer samples.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	defer stop()
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	savePeaks := func(body string) {
		if err := replaceFile(*peak, body); err != nil {
			fmt.Fprintln(os.Stderr, "proofrun task-sample:", err)
		}
	}
	sampleTasks(ctx, ticker.C, time.Now, "/", os.Getpid(), os.Getuid(), samples, savePeaks)
	return 0
}
